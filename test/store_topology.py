#
# Copyright (c) 2026 Oracle and/or its affiliates. All rights reserved.
#
# Licensed under the Universal Permissive License v 1.0 as shown at
#  https://oss.oracle.com/licenses/upl/
#

import unittest

from borneo import (GetResult, IllegalStateException, NoSQLHandleConfig,
                    QueryRequest)
from borneo.client import Client
from borneo.common import PreparedStatement
from borneo.kv import StoreAccessTokenProvider
from borneo.query import QueryDriver, RuntimeControlBlock, TopologyInfo


class TestStoreTopology(unittest.TestCase):

    def setUp(self):
        config = NoSQLHandleConfig(
            'http://localhost:8080', StoreAccessTokenProvider())
        self.client = Client(config, None)

    def tearDown(self):
        self.client.shut_down()

    def testBaseTopology(self):
        self._cache_store_topologies(
            TopologyInfo(42, [1, 2, 3], store_name='A'),
            TopologyInfo(8, [5, 7], store_name='B'))
        prepared_a = self._prepared_statement('A')
        prepared_b = self._prepared_statement('B')
        request_a = QueryRequest().set_prepared_statement(prepared_a)
        request_b = QueryRequest().set_prepared_statement(prepared_b)
        rcb_a = self._create_rcb(request_a)
        rcb_b = self._create_rcb(request_b)

        self._cache_store_topologies(TopologyInfo(9, [11], store_name='B'))
        self._cache_store_topologies(TopologyInfo(7, [2], store_name='B'))

        base_a = rcb_a.get_base_topo()
        self.assertEqual(base_a.get_store_name(), 'A')
        self.assertEqual(base_a.get_shard_ids(), [1, 2, 3])
        base_b = rcb_b.get_base_topo()
        self.assertEqual(base_b.get_store_name(), 'B')
        self.assertEqual(base_b.get_seq_num(), 8)
        self.assertEqual(base_b.get_shard_ids(), [5, 7])
        self.assertEqual(request_b.copy_internal().get_store_topo_seq_nums(),
                         {'A': 42, 'B': 8})

        new_request = QueryRequest().set_prepared_statement(prepared_b)
        new_base = self._create_rcb(new_request).get_base_topo()
        self.assertEqual(new_base.get_seq_num(), 9)
        self.assertEqual(new_base.get_shard_ids(), [11])
        self.assertEqual(new_request.copy_internal().get_store_topo_seq_nums(),
                         {'A': 42, 'B': 9})

    def testMissingStoreTopology(self):
        self._cache_store_topologies(TopologyInfo(42, [1], store_name='A'))
        self._cache_legacy_topology(17, [4])
        request = QueryRequest().set_prepared_statement(
            self._prepared_statement('B'))
        with self.assertRaisesRegex(
                IllegalStateException,
                r'Missing topology for prepared query store B\. '
                r'Prepare the query again\.'):
            self._create_rcb(request)

    def testMissingLegacyTopology(self):
        self._cache_store_topologies(TopologyInfo(42, [1], store_name='A'))
        prepared = self._prepared_statement(None)
        request = QueryRequest().set_prepared_statement(prepared)
        with self.assertRaisesRegex(
                IllegalStateException,
                r'Missing legacy topology for prepared query\. '
                r'Prepare the query again\.'):
            self._create_rcb(request)

        self._cache_legacy_topology(17, [4])

        result = GetResult()
        result.set_topology_info(18, [5])
        # An empty store topology list takes precedence over legacy topology
        result.set_store_topologies([])
        # The cache should not change
        self.client.update_cached_topology(result)
        self.client.update_cached_topology(GetResult())

        request = QueryRequest().set_prepared_statement(prepared)
        base = self._create_rcb(request).get_base_topo()
        self.assertIsNone(base.get_store_name())
        self.assertEqual(base.get_seq_num(), 17)
        self.assertEqual(base.get_shard_ids(), [4])
        self.assertEqual(request.copy_internal().get_topo_seq_num(), 17)

    def testInternalRequestTopology(self):
        self._cache_store_topologies(TopologyInfo(8, [5, 7], store_name='B'))
        request = QueryRequest().set_prepared_statement(
            self._prepared_statement('B'))
        request.set_topo_seq_num(5)
        request.set_store_topo_seq_nums({'B': 5})
        rcb = self._create_rcb(request)

        self._cache_store_topologies(TopologyInfo(9, [11], store_name='B'))

        self.assertEqual(rcb.get_base_topo().get_seq_num(), 8)
        self.assertEqual(request.get_topo_seq_num(), -1)
        self.assertEqual(request.get_store_topo_seq_nums(), {'B': 8})
        internal = request.copy_internal()
        self.assertEqual(internal.get_topo_seq_num(), -1)
        self.assertEqual(internal.get_store_topo_seq_nums(), {'B': 8})

    def _cache_store_topologies(self, *topologies):
        result = GetResult()
        result.set_store_topologies(list(topologies))
        self.client.update_cached_topology(result)

    def _cache_legacy_topology(self, seq_num, shard_ids):
        result = GetResult()
        result.set_topology_info(seq_num, shard_ids)
        self.client.update_cached_topology(result)

    def _create_rcb(self, request):
        driver = QueryDriver(request)
        driver.set_client(self.client)
        return RuntimeControlBlock(driver, None, 1, 1, None)

    @staticmethod
    def _prepared_statement(store_name):
        # Initializing the RCB only requires the prepared statement's metadata.
        return PreparedStatement(
            sql_text='SELECT * FROM T', query_plan=None, query_schema=None,
            proxy_statement=bytearray(10), driver_plan=None, num_iterators=1,
            num_registers=1, external_vars=None, store_name=store_name,
            namespace=None, table_name='T',
            operation=PreparedStatement.OPCODE_SELECT)


if __name__ == '__main__':
    unittest.main()
