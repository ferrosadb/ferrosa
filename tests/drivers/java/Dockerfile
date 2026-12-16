FROM mirror.gcr.io/library/maven:3.9-eclipse-temurin-21 AS builder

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

FROM mirror.gcr.io/library/eclipse-temurin:21-jre

WORKDIR /tests
COPY --from=builder /tests/target/classes /tests/classes
COPY --from=builder /root/.m2/repository /root/.m2/repository
COPY --from=builder /tests/pom.xml /tests/pom.xml

# Copy dependencies to a flat lib directory for simpler classpath
COPY --from=builder /tests/target/dependency /tests/lib

CMD ["java", "-cp", "classes:lib/*", "ferrosa.test.CqlSmokeTest"]
