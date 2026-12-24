# Read Me First
The following was discovered as part of building this project:

* The original package name 'com.labcqrs.java-spring-cqrs' is invalid and this project uses 'com.labcqrs.javaspringcqrs' instead.

# Maven modules

* `common`: shared code.
* `query`: independent read-side Spring Boot application on port 8082; depends on `common`.
* `command`: independent write-side Spring Boot application on port 8080; depends on `common`.
* Project root: parent and aggregator POM for building all modules.

Place Java sources in each module's `src/main/java` and tests in `src/test/java`.
Each application scans its own package and has its own `application.yaml`.

The project requires the Java version configured in the parent POM. From the
project root, build and test all modules with `mvn clean verify`. Start
`CommandApplication` and `QueryApplication` separately in VS Code, or run the
packaged applications in separate terminals:

```sh
java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar
java -jar query/target/java-spring-cqrs-query-0.0.1-SNAPSHOT.jar
```

The command application requires MySQL; the query application requires MongoDB.
Both use the Kafka broker configured in their respective Kafka configuration
classes. The provided Docker Compose file starts the databases; its Kafka
services are commented out.

In VS Code, open the project root and accept the Java project configuration update
after editing the POMs. The Maven Wrapper scripts currently have no
`.mvn/wrapper/maven-wrapper.properties`; use an installed Maven until it is restored.

# Getting Started

### Reference Documentation
For further reference, please consider the following sections:

* [Official Apache Maven documentation](https://maven.apache.org/guides/index.html)
* [Spring Boot Maven Plugin Reference Guide](https://docs.spring.io/spring-boot/4.2.1/maven-plugin)
* [Create an OCI image](https://docs.spring.io/spring-boot/4.2.1/maven-plugin/build-image.html)
* [Spring Web](https://docs.spring.io/spring-boot/4.2.1/reference/web/servlet.html)
* [Validation](https://docs.spring.io/spring-boot/4.2.1/reference/io/validation.html)
* [Spring Data JPA](https://docs.spring.io/spring-boot/4.2.1/reference/data/sql.html#data.sql.jpa-and-spring-data)
* [Spring Data MongoDB](https://docs.spring.io/spring-boot/4.2.1/reference/data/nosql.html#data.nosql.mongodb)
* [Spring for Apache Kafka](https://docs.spring.io/spring-boot/4.2.1/reference/messaging/kafka.html)

### Guides
The following guides illustrate how to use some features concretely:

* [Building a RESTful Web Service](https://spring.io/guides/gs/rest-service/)
* [Serving Web Content with Spring MVC](https://spring.io/guides/gs/serving-web-content/)
* [Building REST services with Spring](https://spring.io/guides/tutorials/rest/)
* [Validation](https://spring.io/guides/gs/validating-form-input/)
* [Accessing Data with JPA](https://spring.io/guides/gs/accessing-data-jpa/)
* [Accessing data with MySQL](https://spring.io/guides/gs/accessing-data-mysql/)
* [Accessing Data with MongoDB](https://spring.io/guides/gs/accessing-data-mongodb/)

### Maven Parent overrides

Due to Maven's design, elements are inherited from the parent POM to the project POM.
While most of the inheritance is fine, it also inherits unwanted elements like `<license>` and `<developers>` from the parent.
To prevent this, the project POM contains empty overrides for these elements.
If you manually switch to a different parent and actually want the inheritance, you need to remove those overrides.

