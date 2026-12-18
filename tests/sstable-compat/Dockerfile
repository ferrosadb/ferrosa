# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds Cassandra from source and generates SSTable test fixtures.
#
# Usage:
#   docker build -t ferrosa-sstable-gen -f tests/sstable-compat/Dockerfile .
#   docker run --rm -v ./ferrosa-sstable/tests/fixtures/cassandra_generated:/output ferrosa-sstable-gen

FROM eclipse-temurin:17-jdk AS builder

# Install Ant for Cassandra build
RUN apt-get update && apt-get install -y ant python3 && rm -rf /var/lib/apt/lists/*

WORKDIR /cassandra
COPY cassandra/ .

# Build Cassandra (needed for CQLSSTableWriter classes)
RUN ant build -q 2>/dev/null || ant build

# Compile our fixture generator
COPY tests/sstable-compat/CassandraSSTableWriter.java /gen/
RUN javac -cp "build/classes/main:lib/*" /gen/CassandraSSTableWriter.java -d /gen/

FROM eclipse-temurin:17-jre

COPY --from=builder /cassandra/build/classes/main /cassandra/classes
COPY --from=builder /cassandra/lib /cassandra/lib
COPY --from=builder /gen/*.class /gen/

CMD ["java", "-cp", "/gen:/cassandra/classes:/cassandra/lib/*", \
     "CassandraSSTableWriter", "/output"]
