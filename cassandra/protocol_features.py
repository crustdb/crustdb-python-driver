# Copyright 2020 ScyllaDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by CRustDB: keeps the sharding metadata, drops the tablet, LWT and rate-limit extensions and adds the CRustDB P/E extension.

"""
Protocol extensions negotiated through the SUPPORTED and STARTUP messages.

Ported from the ScyllaDB Python driver 3.29.11 (``cassandra/protocol_features.py``)
for its sharding metadata, plus the CRustDB effective-shard extension. The
Scylla tablet, LWT metadata and rate-limit extensions are not carried: CRustDB
does not advertise them and this driver does not use tablets.
"""

import logging

from cassandra.shard_info import _ShardingInfo

log = logging.getLogger(__name__)


CRUSTDB_SHARDING = "CRUSTDB_SHARDING"
CRUSTDB_EFFECTIVE_SHARDS = "CRUSTDB_NR_SHARDS"
# Upper bound of the physical and effective shard counts accepted from a
# CRustDB node; larger advertisements leave the extension disabled.
CRUSTDB_MAX_SHARDS = 96


class ProtocolFeatures(object):
    shard_id = 0
    sharding_info = None
    crustdb_sharding = False

    def __init__(self, shard_id=0, sharding_info=None):
        self.shard_id = shard_id
        self.sharding_info = sharding_info

    @staticmethod
    def parse_from_supported(supported):
        shard_id, sharding_info = ProtocolFeatures.parse_sharding_info(supported)
        features = ProtocolFeatures(shard_id, sharding_info)
        if sharding_info and "1" in supported.get(CRUSTDB_SHARDING, ()):
            try:
                effective = int(supported.get(CRUSTDB_EFFECTIVE_SHARDS, (None,))[0])
                if 1 <= effective <= sharding_info.shards_count <= CRUSTDB_MAX_SHARDS:
                    sharding_info.effective_shards = effective
                    features.crustdb_sharding = True
            except (TypeError, ValueError, IndexError):
                pass
        return features

    def add_startup_options(self, options):
        if self.crustdb_sharding:
            options[CRUSTDB_SHARDING] = "1"

    @staticmethod
    def parse_sharding_info(options):
        shard_id = options.get('SCYLLA_SHARD', [''])[0] or None
        shards_count = options.get('SCYLLA_NR_SHARDS', [''])[0] or None
        partitioner = options.get('SCYLLA_PARTITIONER', [''])[0] or None
        sharding_algorithm = options.get('SCYLLA_SHARDING_ALGORITHM', [''])[0] or None
        sharding_ignore_msb = options.get('SCYLLA_SHARDING_IGNORE_MSB', [''])[0] or None
        shard_aware_port = options.get('SCYLLA_SHARD_AWARE_PORT', [''])[0] or None
        shard_aware_port_ssl = options.get('SCYLLA_SHARD_AWARE_PORT_SSL', [''])[0] or None
        log.debug("Parsing sharding info from message options %s", options)

        if not (shard_id or shards_count or partitioner == "org.apache.cassandra.dht.Murmur3Partitioner" or
            sharding_algorithm == "biased-token-round-robin" or sharding_ignore_msb):
            return 0, None

        return int(shard_id), _ShardingInfo(shard_id, shards_count, partitioner, sharding_algorithm, sharding_ignore_msb,
                                            shard_aware_port, shard_aware_port_ssl)
