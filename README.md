# Apache Kafka

https://www.youtube.com/watch?v=NWLwGtkBrkQ&t=3772s

https://www.youtube.com/watch?v=2YnutJ8tNos&t=2847s

Apache Kafka is an **open-source, distributed event streaming platform**. It is designed to handle vast amounts of data in real-time and run effectively in a distributed environment.

### **Event Streaming Explained**

Event streaming is the practice of continuously capturing data as a stream of **events** in real-time, storing these events durably in a timeline-like log, and allowing various systems to react to them immediately or later.

### The Coffee Shop Analogy

To illustrate the problem Kafka solves, a coffee shop scenario is used:

- **The Problem (Inefficient, Tightly-Coupled System):** A cashier takes an order (an event) and must manually run to the chef, manager, and waiter to inform each of them. This model is not scalable and creates a bottleneck when many orders arrive.
- **The Solution (Decoupled, Scalable System):** The cashier enters the order into a central **digital display board** (analogous to a Kafka topic). The chef, manager, and waiter (the **consumers**) all watch this board independently and act on new orders in real-time.
- **Benefits of the Solution:**
    
    ◦ **Decoupling:** The cashier is no longer directly communicating with every staff member.
    
    ◦ **Scalability:** More chefs or waiters can be added without changing the core workflow; they just need to watch the board.
    
    ◦ **Asynchronous Operation:** The manager can log orders at a different pace than the chef, who needs to react immediately.
    
    ◦ **Replayability:** The digital board keeps a record of past orders.
    

![image.png](Apache%20Kafka/image.png)

### **Data Passing Methods Comparison**

Kafka's event streaming is one of several ways to pass data between systems.

![image.png](Apache%20Kafka/image%201.png)

### **The WhatsApp Group Analogy**

Kafka's functionality can be compared to a WhatsApp group chat to make it more intuitive.

- **Producer:** A person who sends a message to the group.
- **Kafka Topic:** The group chat itself, which is a dedicated channel for a specific conversation.
- **Consumer:** A person in the group who reads the messages.
- **Key Features Mirrored in Kafka:**
    
    ◦ **Persistence & Offsets:** If a group member is offline, they don't miss messages. When they come back online, they can read all the messages they missed, starting from where they left off.
    
    ◦ **Ordering:** Messages are stored and displayed in the order they were sent.
    
    ◦ **Broadcast:** A single message is sent to all members (consumers) of the group.
    

### **Kafka Architecture and Components**

**1.1 Producers**

- **Who they are:** Clients (applications) that send data to Kafka.
- **What they do:** Publish (write) messages to **topics**.
- Example: A website tracking system sending clickstream data to Kafka.

**1.2 Topics**

![6.jpg](Apache%20Kafka/8f5114f9-6f98-45a6-930c-09ee2999d0f5.png)

- **Definition:** A *category* or *feed name* where messages are stored.
- Think of it as a folder in which similar messages are grouped.
- Each topic is **split into partitions** for scalability and parallelism.

**1.3 Partitions**

![7.jpg](Apache%20Kafka/b53d8423-8aa9-4b0a-9ab9-d3159785c5f7.png)

- A **topic** is divided into **multiple partitions**.
- Each partition is an **ordered, immutable sequence** of records.
- Each record within a partition has a unique **offset** (like an index).

Example:

```
Topic: UserActivity
Partition 0 -> messages 0,1,2,3...
Partition 1 -> messages 0,1,2,3...
```

Partitions allow Kafka to **scale horizontally** by distributing data across brokers.

**1.4 Brokers**

![5.jpg](Apache%20Kafka/2fb7a650-2ee3-45b6-80fa-ad448070865c.png)

- **Definition:** Kafka servers that store data and serve clients.
- A **Kafka cluster** is made up of multiple brokers.
- Each broker:
    - Handles a subset of partitions.
    - Communicates with the Kafka controller (which manages leadership, etc.)
- Each partition has:
    - **One leader** broker (handles all read/write requests).
    - **Zero or more followers** (replicas for fault tolerance).

**1.5 Consumers**

- **Who they are:** Applications that read data from Kafka.
- **What they do:** Subscribe to topics and process records.
- Consumers belong to **consumer groups**.
    - Kafka assigns partitions to consumers in a group so each message is read **by only one consumer in that group**.
    - Different groups can read the same data independently.

**1.6 ZooKeeper (in older versions) / Kafka Controller (newer versions)**

![4.jpg](Apache%20Kafka/33f1c348-5d0a-41f3-ae44-89d84ff92e12.png)

- **Old architecture:** ZooKeeper managed metadata, brokers, and cluster coordination.
- **New architecture (Kafka 2.8+):** Kafka’s internal **controller quorum** replaces ZooKeeper (called *KRaft mode*).

| Term | WhatsApp Analogy | Kafka Definition |
| --- | --- | --- |
| **Event** | A single message sent in a group chat. | A single unit of data or message flowing through Kafka, consisting of the event itself and its associated data (e.g., `orderId`, `amount`). |
| **Producer** | The sender of a message. | An application or service that publishes (writes) events to Kafka topics. |
| **Consumer** | A person who reads the message. | An application or service that subscribes to topics to read and process events. |
| **Topic** | A specific group chat (e.g., "Family", "Work"). | A named category or feed to which events are published. It provides message segregation. |
| **Partition** | Sub-threads within a large group for organization. | A topic is split into multiple partitions to enable parallel processing, scalability, and higher throughput. Ordering is guaranteed only within a partition. |
| **Consumer Group** | A team of people reading and responding to messages. | A group of consumers that share the workload of reading from a topic. Each partition is consumed by only one consumer within the group at any given time. |
| **Offset** | A bookmark showing your last read message. | A unique, sequential ID for each message within a partition that tracks how much a consumer has read. |
| **Broker** | A WhatsApp server that stores and routes messages. | A single Kafka server. Multiple brokers form a Kafka cluster for fault tolerance and scalability. |
| **Zookeeper** | A group admin managing members and settings. | An external service used by older Kafka versions to manage cluster metadata, leader election, and configuration. (Being replaced by K-raft mode). |

### **Internal Working: How Kafka Flows Data**

Let’s trace how data moves from producer → topic → consumer.

**Step 1: Producer sends message**

- Producer picks a **topic** to write to.
- Kafka client library determines **which partition** to send the message to.
    - Either by key-based hashing or round-robin.
- The message is batched and sent to the **leader broker** of that partition.

**Step 2: Broker stores message**

- Broker writes the message **sequentially** to a **log file** (append-only).
- This makes Kafka extremely fast — no random writes.
- Messages are also **replicated** to follower brokers.
    - Each follower pulls data from the leader to keep copies in sync.

**Step 3: Acknowledgement to Producer**

- Once the leader (and optionally followers) confirm the write,
    - The broker sends an **ACK** back to the producer.
- Depending on `acks` setting:
    - `acks=0`: No acknowledgment.
    - `acks=1`: Leader-only acknowledgment.
    - `acks=all`: Wait for all replicas to confirm.

**Step 4: Consumers fetch messages**

- Consumers poll brokers for new data.
- Each consumer keeps track of its **offset** — where it last read.
    - Stored in a special Kafka topic called `__consumer_offsets`.
- Consumers can **replay messages** by resetting offsets.

**Step 5: Fault Tolerance & Replication**

- If a broker (leader) fails:
    - One of its in-sync replicas (ISRs) becomes the **new leader**.
    - The controller manages this automatically.
- This ensures **no data loss** and **high availability**.

### Kafka Storage Internals

- Each partition = a **log file** on disk.
- Messages are stored sequentially with offsets.
- Kafka doesn’t delete old messages immediately.
    - Retention policies:
        - Time-based (e.g., keep data for 7 days)
        - Size-based (e.g., keep last 10 GB)
- This allows **multiple consumers** to reprocess old data.

### Some Doubts

1. Question: “Regarding Kafka, I have a doubt. So I can imagine it as, let's say, there are four consumers in a consumer group, and they are consuming data from a single topic, which has multiple partitions. So if there is one consumer from that consumer group consuming the data from a single partition, the same partition will not be streaming the data to the other consumers in the same group, right?”
    
    Answer:
    
    Exactly, you've got it! In Kafka, within a consumer group, each partition of a topic is consumed by only one consumer at a time. This means that if you have multiple consumers in the same group, Kafka will distribute the partitions among them, so each consumer gets one or more unique partitions. As a result, the same partition won't be read by multiple consumers in that group, ensuring that each message is processed only once by the group. This design helps with load balancing and parallel processing.
    
2. Question: “So let's say there is a scenario where we have four consumers in a consumer group and they are assigned to a single topic, which has three partitions. Then, how will the unique partition be assigned to each consumer in the same group?”
    
    Answer:
    
    In that scenario, since there are four consumers but only three partitions, what happens is that the partitions will be distributed among the consumers in the group, but not every consumer will get a partition. Essentially, the three partitions will be assigned to three of the consumers, and the fourth consumer will remain idle because there's no extra partition to assign to it.
    
    In other words, the consumers in the group will share the load of the partitions, and any consumer without a partition will just remain idle until the number of partitions increases or until the group configuration changes.
    

### **Additional Kafka Terms**

- **Retention:** How long Kafka stores messages in a topic (e.g., 7 days).
- **Replication:** The practice of keeping copies of partitions on multiple brokers for fault tolerance.
- **Dead Letter Queue (DLQ):** A topic where messages that failed to be processed by a consumer are sent for later analysis.
- **Kafka Connect:** A framework for connecting Kafka with external systems like databases and cloud services.
- **Kafka Streams:** A client library for building real-time stream processing applications that read from and write to Kafka.

![1.jpg](Apache%20Kafka/df166cb4-6f80-47b7-baec-fc57509a64ae.png)

### **Kafka vs. RabbitMQ: A Comparative Analysis**

| Feature | Apache Kafka | RabbitMQ |
| --- | --- | --- |
| **Model** | Event Streaming (Log-based) | Message Queuing |
| **Message Storage** | Keeps all messages for a configurable retention period. | Deletes a message after it is successfully consumed. |
| **Best For** | High-throughput, real-time analytics, data replay. | Traditional task queuing, short-lived jobs. |
| **Persistence** | Designed for long-term storage and replayability. | Designed for short-term message delivery. |
| **Ordering** | Guarantees message order **within a partition**. | No strict ordering guarantee by default. |
| **Throughput** | Very High | Moderate |

### Let’s set up Zookeeper and Kafka on the system

```
docker run -d --name zookeeper -p 2181:2181 -e ZOOKEEPER_CLIENT_PORT=2181 -e ZOOKEEPER_TICK_TIME=2000 confluentinc/cp-zookeeper:7.5.0
```

| Part | Meaning |
| --- | --- |
| `docker run` | Tells Docker to run a new container. |
| `-d` | Runs the container in the background (detached mode). |
| `--name zookeeper` | Names this container **zookeeper** (easy to refer to later). |
| `-p 2181:2181` | Maps your **host’s port 2181** to the container’s **port 2181**. This allows other apps (like Kafka) on your computer to connect to Zookeeper. |
| `-e ZOOKEEPER_CLIENT_PORT=2181` | Sets the environment variable inside the container — it tells Zookeeper which port clients should connect to. |
| `-e ZOOKEEPER_TICK_TIME=2000` | Tells Zookeeper how much one “tick” is — basically, it’s a timing unit (here 2000 ms = 2 seconds). Zookeeper uses ticks for heartbeats and timeouts. |
| `confluentinc/cp-zookeeper:7.5.0` | The image used — it’s Zookeeper provided by Confluent (version 7.5.0). |

Summary:

This command starts a **Zookeeper service** inside a Docker container.

Zookeeper is responsible for managing and coordinating Kafka brokers.

You must start Zookeeper **before** starting Kafka.

```
docker run -d --name kafka -p 9092:9092 -e KAFKA_BROKER_ID=1 -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 --link zookeeper confluentinc/cp-kafka:7.5.0
```

| Part | Meaning |
| --- | --- |
| `docker run` | Runs a new Kafka container. |
| `-d` | Runs in the background. |
| `--name kafka` | Names this container **kafka**. |
| `-p 9092:9092` | Maps your host’s port 9092 to Kafka’s port 9092 — this is how you connect to Kafka from your local system or apps. |
| `-e KAFKA_BROKER_ID=1` | Gives this Kafka instance a unique broker ID (useful when you have multiple brokers). |
| `-e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181` | Tells Kafka how to connect to Zookeeper. It uses the container name `zookeeper` (thanks to `--link`) and port `2181`. |
| `-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092` | Defines how Kafka “advertises” itself — clients will connect to this address. It should match your machine’s hostname or IP. |
| `-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` | Controls internal Kafka topic replication. Since we’re running only one broker, it’s set to 1. |
| `--link zookeeper` | Allows this Kafka container to communicate with the Zookeeper container by linking them (though this method is now **deprecated**). |
| `confluentinc/cp-kafka:7.5.0` | The Docker image for Kafka (also from Confluent, version 7.5.0). |

Summary:

This command starts a **Kafka broker** container and connects it to the running **Zookeeper** container.

Kafka uses Zookeeper to keep track of brokers, topics, partitions, and cluster information.

Go inside the Kafka Container: So, you could run commands inside it.

```

> docker exec -it kafka bash

// Create topic with name: "my-topic"
> kafka-topics --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

//Explained:
--kafka-topics	CLI tool used to manage Kafka topics.
--create	Tells Kafka to create a new topic.
--topic my-topic	The name of your topic (you can change my-topic to any name).
--bootstrap-server localhost:9092	The address of your Kafka broker — this is how the CLI connects to Kafka.
--partitions 3	Creates 3 partition for the topic (you can increase this number if you want parallel processing).
--replication-factor 1	Number of replicas of this topic’s data (use 1 since you have only one broker).

// List the topics in the kafka broker
> kafka-topics --list --bootstrap-server localhost:9092

//Explained:
--kafka-topics	Kafka’s command-line tool to manage topics.
--list	Lists all topics present in the Kafka cluster.
--bootstrap-server localhost:9092	Tells the CLI which Kafka broker to connect to (in this case, the one running on your local machine at port 9092).

> kafka-topics --describe --topic my-topic --bootstrap-server localhost:9092

//Explained:
--kafka-topics	Kafka CLI tool to manage and inspect topics.
--describe	Displays detailed information about the topic.
--topic my-topic	The name of the topic you want to inspect.
--bootstrap-server localhost:9092	The Kafka broker to connect to.

> kafka-console-producer --topic my-topic --bootstrap-server localhost:9092

//Explained
--kafka-console-producer	Kafka’s built-in command-line tool to produce messages to a topic.
--topic my-topic	The topic name where you want to send messages.
--bootstrap-server localhost:9092	The address of your running Kafka broker.

> kafka-console-consumer --topic my-topic --bootstrap-server localhost:9092 --from-beginning

//Explained
kafka-console-consumer	Kafka’s command-line tool used to consume (read) messages from a topic.
--topic my-topic	The topic name from which you want to read messages.
--bootstrap-server localhost:9092	The Kafka broker address your consumer connects to.
--from-beginning	Tells the consumer to read all old messages stored in the topic (from the start). If you skip this flag, it will only read new messages that arrive after the consumer starts.

> kafka-console-consumer --topic my-topic --bootstrap-server localhost:9092 --group my-group --from-beginning

//Explained
--group my-group Defines a consumer group name (here it’s my-group). Consumers with the same group name share messages among themselves

> kafka-console-consumer --topic my-topic-new --bootstrap-server localhost:9092 --group my-group --from-beginning --property print.partition=true

> kafka-console-producer --topic my-topic --bootstrap-server localhost:9092 --property "parse.key=true" --property "key.separator=:"

//Explained
--kafka-console-producer	CLI tool to send messages to a Kafka topic.
--topic my-topic	The topic where messages will be sent.
--bootstrap-server localhost:9092	The Kafka broker address to connect to.
--property "parse.key=true"	Enables key-value message mode — Kafka will separate key and value using a defined separator.
--property "key.separator=:"	Defines the character used to separate the key from the value (in this case, a colon :).

> kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group my-group

//Explained
--kafka-consumer-groups	Kafka CLI tool for managing and monitoring consumer groups.
--bootstrap-server localhost:9092	The Kafka broker to connect to.
--describe	Displays detailed information about the specified consumer group.
--group my-group	The name of the consumer group you want to inspect.
```

### Spring Cloud Functions (SCF)

Spring Cloud Functions (SCF) is a significant project within the Spring ecosystem, designed to simplify the development of business logic by focusing purely on functions and minimizing boilerplate code.

Here are detailed notes about Spring Cloud Functions based on the provided sources:

**1. Definition and Purpose**

- **Definition:** Spring Cloud Function is a Spring project that enables developers to write business logic via functions. It provides a uniform programming model that supports running applications standalone or across various serverless providers.
- **Core Goal:** SCF promotes the implementation of business logic via functions and decouples the development lifecycle. It allows you to write a single Java function (a supplier, a function, or a consumer) and then bind it to a destination, such as HTTP, a message broker (like Kafka or Rabbit MQ), or a Lambda, using **configuration alone**.
- **Problem Solved (Boilerplate Reduction):** SCF eliminates the need for extensive boilerplate code, such as controllers and service layers, especially for simple REST APIs. For example, if you just need an API to return the uppercase of an input, SCF allows you to expose that logic with minimal configuration. This is particularly useful for simple services like sending notifications or emails.

**2. Core Concepts and Functional Interfaces**

To use Spring Cloud Functions, it is important to understand Java functions. SCF leverages built-in Java functional interfaces from the `java.util.function` package:

- **Function:** Takes an input of type T and returns an output of type R. An example is a function that accepts a `String` and returns the `String` in uppercase.
- **Consumer:** Takes an input of type T, performs an action (like logging or printing), but returns nothing.
- **Supplier:** Takes no input but returns a value of type T.

**3. Implementation and Configuration**

**Dependencies and Setup:**

- Since SCF is a Spring Cloud project, setting up Maven requires including the **Spring Cloud version** property and the **dependency management** tag.
- A core dependency is **spring-cloud-function-context**.
- To expose a function as a web endpoint (REST API), the **spring-cloud-starter-function-web** dependency is needed.

**Defining the Function:**

- The function must be defined as a **Spring @Bean** within a configuration class (annotated with `@Configuration`).
- The function definition specifies the input and return types using the generic functional interfaces (e.g., `public Function<String, String> uppercase()`).

**Configuration for Binding (e.g., HTTP Binding):**

Binding the function to an endpoint is achieved through application properties (YAML or `.properties`):

- **Function Definition:** Specifies the function name to be exposed (e.g., `spring.cloud.function.definition: uppercase`).
- **Web Path:** Defines the HTTP endpoint where the function will be exposed (e.g., `function.web.path: /uppercase`).

**4. Relationship with Spring Cloud Stream (SCS)**

Spring Cloud Stream is a lightweight framework used for building event-driven microservices.

- **Internal Usage:** **Spring Cloud Stream uses Spring Cloud Function internally**.
- **Automatic Binding:** SCS leverages SCF concepts to automatically transform your plain Java functions (suppliers, functions, consumers) into event-driven producers or consumers for messaging systems (like Kafka or Rabbit MQ).
- **Abstraction Layer:** This relationship allows developers to write functions without incorporating broker-specific code or low-level classes (e.g., Kafka template classes). If the messaging broker needs to be switched (e.g., from Kafka to Rabbit MQ), changes are typically limited to configuration and binder dependencies, not the function's core logic

### Spring Cloud Streams

Spring Cloud Streams (SCS) is a critical project within the Spring Cloud ecosystem, designed to facilitate the creation of event-driven microservices by abstracting away the complexities of messaging middleware.

Here are detailed notes regarding Spring Cloud Streams (SCS):

**1. Definition and Purpose**

- **Definition:** Spring Cloud Stream is a lightweight framework that forms part of the Spring Cloud project.
- **Goal:** It enables developers to build **highly scalable, event-driven microservices** connected with shared messaging systems.
- **Programming Model:** It provides a flexible programming model built on established and familiar Spring idioms and best practices.

**2. Core Functionality: Abstraction and Decoupling**

The primary benefit of SCS is the **decoupling** of application code from the message broker infrastructure.

- **Broker Agnosticism:** SCS allows developers to write business logic using **plain Java functional interfaces** (suppliers, functions, consumers). It binds these functions to messaging destinations (like topics or queues) without requiring any *broker-specific code* within the application logic.
- **The Problem Solved:** If an application relies directly on broker-specific classes (e.g., Kafka or Rabbit MQ classes), switching the underlying message broker requires rewriting the code everywhere those classes are used, which is cumbersome.
- **The Solution:** SCS acts as an abstraction layer. If the broker changes (e.g., from Kafka to Rabbit MQ), changes are typically limited to updating configuration and binder dependencies, not the function's core logic.
- **Binders:** SCS sits on top of messaging middleware using **binders** to abstract communication. SCS supports various binder implementations, including Rabbit MQ, Kafka Streams, Pulser, and Amazon Kinesis. The Kafka binder, for instance, connects the application to Kafka and ensures that when a function is called, the message goes to the appropriate Kafka topic.

**3. Relationship with Spring Cloud Function (SCF)**

Spring Cloud Stream leverages the capabilities of Spring Cloud Function (SCF).

- **Internal Use:** SCS uses Spring Cloud Function **internally** to bind to the message broker.
- **Automatic Conversion:** SCS automatically turns plain Java functions into event-driven producers or consumers for messaging systems like Kafka, without the developer needing to write low-level code.

![image.png](Apache%20Kafka/image%202.png)

**4. Implementation and Dependencies**

To transition a Spring Boot project to SCS (specifically with Kafka), several dependencies and configurations are required:

| Component | Dependency (Maven) | Purpose |
| --- | --- | --- |
| **Core Stream** | `spring-cloud-stream` | Provides the fundamental framework for creating event-driven applications. |
| **Kafka Binder** | `spring-cloud-stream-binder-kafka` | Connects the application to Kafka, creating the binding mechanism. |
| **Serialization** | `jackson-databind` | Helps convert Java objects (like `RiderLocation`) into the JSON format expected by Kafka topics. |

The project must also include the necessary Spring Cloud version and dependency management configuration in the `pom.xml`.

**5. Configuration (YAML)**

Configuration defines which functions are used, how they are bound, and which broker to target.

A. Function Definition

The application needs to know which function(s) to execute, defined under the `spring.cloud.function` configuration:

- **Function Definition:** Explicitly defines the functional bean(s) to be used (e.g., `sendRiderLocation` and `sendRiderStatus`).

B. Binding Configuration

Bindings define the communication channels, specifying the topic (`destination`) and the format (`content-type`):

- **Producer Bindings (Output):** Use the function name followed by `.out-0` to specify output (e.g., `sendRiderLocation.out-0`).

◦ Example properties include `destination` (the Kafka topic name) and `content-type` (e.g., `application/json`).

◦ This configuration instructs Spring to convert the Java object into JSON text before sending it to Kafka.

- **Consumer Bindings (Input):** Use the function name followed by `.in-0` to specify input (e.g., `processRiderLocation.in-0`).
- **Broker Address:** The location of the Kafka server is defined under `spring.cloud.stream.kafka.binder.brokers`.

C. Supplier Behavior and Polling

- **Supplier Stream:** When a Java `Supplier` function (which takes no input) is used with SCS, it is treated as a **continuous stream of messages**.
- **Controlling Frequency:** The rate at which a supplier produces messages can be controlled using the polling configuration under the stream bindings: `spring.cloud.stream.bindings.[functionName].out-0.poller.fixed-delay`. This property is specified in milliseconds; the default delay is 1 second.

**6. Consuming Messages and Consumer Groups**

SCS uses Kafka's concept of consumer groups to manage workload distribution among multiple consumers.

- **Reading Without a Group:** If multiple consumers are running simultaneously and listening to the same topic *without* being assigned to a group, they will **all read the same messages**.
- **Reading With a Group:** To divide the workload and ensure that messages in a topic are distributed among consumers (and therefore read only once per group), consumers must be assigned to the **same group** using the `group` property in the binding configuration (e.g., `group: riderLocationGroup`). Kafka will then divide the topic's partitions among the consumers in that group.
- **Processing Multiple Topics:** An SCS consumer can be configured to consume messages from multiple topics by defining multiple function bindings that specify different `destination` topics.