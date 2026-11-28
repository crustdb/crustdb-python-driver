"""CRustDB metadata, token arithmetic and pool retirement in the installed Python driver."""

from threading import Condition, Event, Lock, Thread
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cassandra import ConsistencyLevel
from cassandra.c_shard_info import ShardingInfo
from cassandra.cluster import ResponseFuture
from cassandra.connection import ConnectionShutdown
from cassandra.pool import HostConnection
from cassandra.protocol_features import ProtocolFeatures
from cassandra.shard_info import _ShardingInfo


@pytest.mark.parametrize("implementation", [_ShardingInfo, ShardingInfo])
def test_effective_shards_route_tokens_without_changing_physical_count(implementation):
    info = implementation(0, 8, "org.apache.cassandra.dht.Murmur3Partitioner",
                          "biased-token-round-robin", 12, 19042, None)
    for effective in [8, 3, 1, 6, 2, 8]:
        info.effective_shards = effective
        assert info.shards_count == 8
        for token in [-(1 << 63), -(1 << 62), -123456789, 0, 1, 123456789, (1 << 63) - 1]:
            biased = ((token + (1 << 63)) << 12) & ((1 << 64) - 1)
            assert info.shard_id_from_token(token) == (biased * effective) >> 64


@pytest.mark.parametrize("version,effective,enabled", [("1", "3", True), ("2", "3", False),
                                                       ("1", "0", False), ("1", "9", False)])
def test_crustdb_negotiation_preserves_shard_physical_metadata(version, effective, enabled):
    supported = {
        "SCYLLA_SHARD": ["2"], "SCYLLA_NR_SHARDS": ["8"],
        "SCYLLA_PARTITIONER": ["org.apache.cassandra.dht.Murmur3Partitioner"],
        "SCYLLA_SHARDING_ALGORITHM": ["biased-token-round-robin"],
        "SCYLLA_SHARDING_IGNORE_MSB": ["12"],
        "CRUSTDB_SHARDING": [version], "CRUSTDB_NR_SHARDS": [effective],
    }
    features = ProtocolFeatures.parse_from_supported(supported)
    assert features.sharding_info.shards_count == 8
    assert features.crustdb_sharding is enabled
    options = {}
    features.add_startup_options(options)
    assert options.get("CRUSTDB_SHARDING") == ("1" if enabled else None)
    assert features.sharding_info.effective_shards == (3 if enabled else 8)


@pytest.mark.parametrize("negotiated,survivor", [(True, True), (True, False), (False, True)])
def test_physical_retirement_preserves_only_a_usable_negotiated_pool(negotiated, survivor):
    pool = HostConnection.__new__(HostConnection)
    pool._lock = Lock()
    pool._stream_available_condition = Condition()
    pool._trash = set()
    pool._crustdb_refreshing = False
    pool._session = Mock()
    pool._session.submit.return_value = None
    pool.host = Mock()
    pool.shutdown = Mock()
    closed = Mock(lock=Lock(), in_flight=1, is_closed=True,
                  is_defunct=False, signaled_error=False, last_error=None,
                  features=SimpleNamespace(crustdb_sharding=negotiated, shard_id=1))
    pool._connections = {1: closed}
    if survivor:
        pool._connections[0] = SimpleNamespace(is_closed=False, is_defunct=False)

    pool.return_connection(closed)

    assert closed.in_flight == 0
    signal_failure = pool._session.cluster.signal_connection_failure
    if negotiated and survivor:
        signal_failure.assert_not_called()
        pool.shutdown.assert_not_called()
        pool._session.submit.assert_called_once_with(pool._refresh_crustdb_sharding)
        assert set(pool._connections) == {0}
    else:
        signal_failure.assert_called_once_with(pool.host, None, is_host_addition=False)
        pool.shutdown.assert_called_once_with()


class _SendingConnection:
    """A pooled connection whose send either succeeds or finds the socket
    already closed by a physical resize."""

    def __init__(self, shard_id, closed):
        self.closed = closed
        self.lock = Lock()
        self.in_flight = 0
        self.max_request_id = 100
        self.is_closed = False
        self.is_defunct = False
        self.signaled_error = False
        self.last_error = None
        self.orphaned_threshold_reached = False
        self.orphaned_request_ids = set()
        self.features = SimpleNamespace(crustdb_sharding=True, shard_id=shard_id)
        self.sent_cb = None

    def get_request_id(self):
        return 7

    def send_msg(self, msg, request_id, cb, **kwargs):
        if self.closed:
            self.is_closed = True
            raise ConnectionShutdown("connection closed by a physical resize")
        self.sent_cb = cb
        return 10


@pytest.mark.parametrize("caller_cb", [False, True])
def test_send_retry_after_physical_retirement_binds_the_new_connection(caller_cb):
    retired = _SendingConnection(0, closed=True)
    survivor = _SendingConnection(1, closed=False)
    pool = HostConnection.__new__(HostConnection)
    pool._lock = Lock()
    pool._stream_available_condition = Condition()
    pool._trash = set()
    pool._crustdb_refreshing = False
    pool._sharding_info = None
    pool._session = Mock()
    pool._session.submit.return_value = None
    pool.host = Mock()
    pool._connections = {0: retired, 1: survivor}
    borrowed = iter([retired, survivor])
    pool._get_connection_for_routing_key = lambda *args, **kwargs: next(borrowed)

    host = object()
    future = ResponseFuture.__new__(ResponseFuture)
    future.session = SimpleNamespace(_pools={host: pool})
    future.message = SimpleNamespace(consistency_level=ConsistencyLevel.ONE)
    future.query = None
    future.prepared_statement = None
    future._protocol_handler = SimpleNamespace(encode_message=None, decode_message=None)
    future.attempted_hosts = []
    future._errors = {}
    future._metrics = None
    future._connection = None
    future._control_connection_query_attempted = False
    future._current_host = None

    callback = Mock() if caller_cb else None
    request_id = future._query(host, cb=callback)

    assert retired.in_flight == 0
    if caller_cb:
        # A caller's callback may be bound to the retired socket: no retry.
        assert request_id is None
        assert survivor.in_flight == 0 and survivor.sent_cb is None
    else:
        assert request_id == 7
        assert survivor.in_flight == 1
        assert survivor.sent_cb.args[1] is survivor


class _TrashedConnection:
    """A connection retired to the pool trash that still carries one request.

    Returning that request is reactor-thread work that takes the pool lock.
    """

    def __init__(self):
        self.lock = Lock()
        self.in_flight = 1
        self.orphaned_request_ids = set()
        self.is_closed = False
        self.is_defunct = False
        self.closed = False

    def close(self):
        self.closed = True


class _ReactorAnsweredConnection:
    """A new shard connection whose USE response only the reactor thread delivers.

    The reactor first returns the trashed connection's last response, as one
    reactor callback precedes the next in the real event loop.
    """

    def __init__(self, pool, trashed, keyspace_changes):
        self.pool = pool
        self.trashed = trashed
        self.keyspace_changes = list(keyspace_changes)
        self.keyspace = None
        self.uses = []
        self.answered_by_reactor = []
        self.closed = False
        self.orphaned_threshold_reached = False
        self.features = SimpleNamespace(shard_id=1, sharding_info=None)

    def set_keyspace_blocking(self, keyspace):
        reactor_done = Event()

        def reactor():
            self.pool.return_connection(self.trashed)
            reactor_done.set()

        Thread(target=reactor, daemon=True).start()
        # The bound only ends the failing case; the passing case returns as
        # soon as the reactor thread has run.
        self.answered_by_reactor.append(reactor_done.wait(timeout=10))
        if self.keyspace_changes:
            # A concurrent session-wide USE changes the pool keyspace while
            # this connection's own USE round trip is in progress.
            self.pool._keyspace = self.keyspace_changes.pop(0)
        self.uses.append(keyspace)
        self.keyspace = keyspace

    def close(self):
        self.closed = True


@pytest.mark.parametrize("keyspace_changes", [[], ["other"]])
def test_missing_shard_use_runs_outside_the_lock_the_reactor_takes(keyspace_changes):
    pool = HostConnection.__new__(HostConnection)
    pool._lock = Lock()
    pool._stream_available_condition = Condition()
    pool.is_shutdown = False
    pool._keyspace = "ks"
    pool._sharding_info = SimpleNamespace(shards_count=2)
    pool._connections = {0: SimpleNamespace(orphaned_threshold_reached=False)}
    pool._connecting = {1}
    pool._excess_connections = set()
    pool._get_shard_aware_endpoint = lambda: None
    pool._session = Mock()
    pool.host = Mock()
    trashed = _TrashedConnection()
    pool._trash = {trashed}
    conn = _ReactorAnsweredConnection(pool, trashed, keyspace_changes)
    pool._session.cluster.connection_factory.return_value = conn

    pool._open_connection_to_missing_shard(1)

    assert all(conn.answered_by_reactor), "USE waited while holding the reactor's pool lock"
    assert trashed.closed and pool._trash == set()
    assert conn.uses == ["ks", *keyspace_changes]
    assert pool._connections[1] is conn and conn.keyspace == pool._keyspace
    assert not conn.closed and pool._connecting == set()
