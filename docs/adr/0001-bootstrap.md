# ADR 0001 — Java and dependency baseline

Accepted for QF-001.

Use Java 21 and Spring Boot 4.2.0. The [system requirements](https://docs.spring.io/spring-boot/system-requirements.html)
cover Java 21 and Maven 3.9.14. The script-only Apache Wrapper 3.3.4 pins Maven and checks its SHA-256.
The root POM inherits the Boot parent. Only the executable modules apply the packaging plugin.
The common module intentionally builds a metadata-only JAR until shared contracts exist.

The [Boot BOM](https://repo.maven.apache.org/maven2/org/springframework/boot/spring-boot-dependencies/4.2.0/spring-boot-dependencies-4.2.0.pom)
manages Spring AMQP 4.2.0, Flyway 12.11.0 and Testcontainers 2.0.5.
[Springdoc 3.3.0](https://repo.maven.apache.org/maven2/org/springdoc/springdoc-openapi/3.3.0/springdoc-openapi-3.3.0.pom)
uses Boot 4.2.0 as its parent. This checks version alignment only. Add and integration-test
these libraries when their features enter scope.

Boot defaults to JUnit Jupiter 6.1.3. To meet the JUnit 5 requirement, override its BOM
property to 5.14.5 and run plain Jupiter tests against real embedded servers.
Revisit this constraint before adopting Spring Test extensions that require JUnit 6.

The worker includes MVC to serve the same local HTTP health contract as the API.
This adds an embedded server per worker. Provide a distinct SERVER_PORT for each additional
local process. Infrastructure has independent health checks. Application health currently
says nothing about PostgreSQL or RabbitMQ connectivity.
