"""MemoryStore against the contract every SessionStore has to meet."""

import unittest

from agentcore_session_pool import MemoryStore
from store_contract import StoreContract


class MemoryStoreContract(StoreContract, unittest.TestCase):
    def new_store(self):
        return MemoryStore()


if __name__ == "__main__":
    unittest.main()
