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

FROM mirror.gcr.io/library/maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS builder

WORKDIR /tests
COPY pom.xml mvn-retry.sh ./
# Maven repository restored by the Driver Smoke workflow's cache (empty on a
# local run or a cache miss; run-all.sh creates the directory). Anything already
# here is not fetched from Maven Central again.
COPY m2-seed/ /root/.m2/repository/
# Fully qualified, pinned goal: `dependency:resolve` made Maven look the
# `dependency` prefix up on Central first, and one failed lookup failed the job
# (t_ad5a827d). go-offline also fetches the plugins `compile` uses, which the
# pom pins in pluginManagement. mvn-retry.sh retries a failed fetch and names it.
RUN bash mvn-retry.sh -q org.apache.maven.plugins:maven-dependency-plugin:3.6.1:go-offline

COPY CqlSmokeTest.java src/main/java/ferrosa/test/CqlSmokeTest.java
RUN bash mvn-retry.sh -q compile

FROM mirror.gcr.io/library/eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b

WORKDIR /tests
COPY --from=builder /tests/target/classes /tests/classes
COPY --from=builder /root/.m2/repository /root/.m2/repository
COPY --from=builder /tests/pom.xml /tests/pom.xml

# Copy dependencies to a flat lib directory for simpler classpath
COPY --from=builder /tests/target/dependency /tests/lib

CMD ["java", "-cp", "classes:lib/*", "ferrosa.test.CqlSmokeTest"]
