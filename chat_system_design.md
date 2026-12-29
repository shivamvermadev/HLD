# Chat System Design — Complete System Design Interview Guide

A detailed HLD + LLD design for a real-time chat application similar to WhatsApp, Telegram, or Messenger.

The design covers one-to-one and group conversations, WebSocket communication, message persistence, delivery guarantees, Kafka, offline synchronization, receipts, media sharing, scaling, failure handling, and Java-oriented LLD.

> **Note on diagrams:** The diagrams below are embedded from publicly accessible image URLs. An internet connection is required to display them in a Markdown viewer. The architecture and sequence diagrams are illustrative reference diagrams; the written design remains the source of truth for the specific architecture described here.

## Table of contents

1. [Requirements](#1-requirements)
2. [Capacity estimation](#2-capacity-estimation)
3. [High-level architecture](#3-high-level-architecture)
4. [Database design](#4-database-design)
5. [Message sending flow](#5-message-sending-flow)
6. [WebSocket Gateway](#6-websocket-gateway--detailed-design)
7. [Online / offline presence](#7-online--offline-presence)
8. [Message delivery guarantees](#8-message-delivery-guarantees)
9. [Message ordering](#9-message-ordering)
10. [Offline message handling](#10-offline-message-handling)
11. [Read and delivery receipts](#11-read-receipts-and-delivery-receipts)
12. [Group chat architecture](#12-group-chat-architecture)
13. [Media sharing](#13-media-sharing-architecture)
14. [API design](#14-api-design)
15. [Kafka architecture](#15-kafka-architecture--detailed-design)
16. [Scaling the system](#16-scaling-the-system)
17. [Unread message count](#17-unread-message-count)
18. [Typing indicators](#18-typing-indicators)
19. [Security architecture](#19-security-architecture)
20. [Failure scenarios](#20-failure-scenarios-and-their-solutions)
21. [Design trade-offs](#21-important-design-trade-offs)
22. [Low-level design](#22-low-level-design-lld)
23. [End-to-end architecture](#23-end-to-end-architecture)
24. [Interviewer follow-up questions](#24-interviewer-follow-up-questions)
25. [Interview discussion plan](#25-what-to-prioritize-in-an-amazon-system-design-interview)
26. [Suggested deep-dive order](#26-suggested-order-for-deeper-preparation)

---

# 1. Requirements

## 1.1 Functional requirements

| Feature | Description |
|---|---|
| User registration | Users can register and log in |
| One-to-one chat | Two users can exchange messages |
| Group chat | Multiple users can exchange messages |
| Real-time messaging | Messages arrive without refreshing |
| Online status | Show whether a user is online |
| Last seen | Show the user's last active timestamp |
| Delivery receipt | Show when a message reaches recipient's device |
| Read receipt | Show when recipient reads a message |
| Message history | Fetch previous messages |
| Media sharing | Send images, videos and documents |
| Offline messaging | Store messages until recipient reconnects |
| Push notifications | Notify offline users |

## 1.2 Non-functional requirements

- **Low latency:** Messages should be delivered in near real time.
- **High availability:** Chat should continue working despite individual server failures.
- **Scalability:** Support millions of concurrent users.
- **Durability:** Once a message is acknowledged as accepted, it should not be lost.
- **Ordering:** Messages within a conversation should be displayed in the correct order.
- **Consistency:** Delivery and read statuses should eventually become consistent.
- **Security:** Authentication, authorization and encryption.

## 1.3 Scope and assumptions

For this design, assume:

- 100 million registered users.
- 10 million daily active users.
- 2 million concurrent connections during peak hours.
- One-to-one and group messaging.
- Maximum group size of 1,000 members.
- Text and media messages.

We initially design a centralized messaging system and then discuss how it scales.

---

# 2. Capacity Estimation

Assumptions:

- Daily active users (DAU) = 10 million.
- Average messages sent per user per day = 40.
- Average message payload = 1 KB.

## 2.1 Messages per day

\[
10M \times 40 = 400M
\]

**400 million messages/day.**

## 2.2 Average messages per second

\[
QPS = \frac{400M}{86400}
\]

\[
QPS \approx 4,630
\]

Assuming peak traffic is 5 times average:

\[
Peak\ QPS \approx 23,150
\]

## 2.3 Storage estimation

Each message is approximately 1 KB.

\[
400M \times 1KB = 400GB/day
\]

For one year:

\[
400GB \times 365 = 146TB
\]

This excludes indexes, replication, metadata, and media files.

## 2.4 Concurrent connections

Assume 2 million users are connected simultaneously.

If each WebSocket connection consumes approximately 20 KB of application-level memory:

\[
2M \times 20KB = 40GB
\]

This memory is distributed across multiple WebSocket servers.

**Important:** WebSocket connections are long-lived. We need to scale connection servers independently of message-processing servers.

---

# 3. High-Level Architecture

![Real-time chat application architecture](https://miro.medium.com/0%2AQEB7BzTo5hLd9F9Y)

The architecture has the following components:

```text
Mobile / Web Clients
        |
        +-----------------------+
        |                       |
        v                       v
   API Gateway            WebSocket Gateway
        |                       |
        v                       v
 REST APIs/Auth           Persistent Connections
        |                       |
        +-----------+-----------+
                    |
                    v
                Chat Service
                    |
       +------------+-------------+
       |            |             |
       v            v             v
  Group Service  Presence      Media Service
                 Service
       |            |             |
       +------------+-------------+
                    |
                    v
              Kafka / Events
                    |
       +------------+-------------+
       |            |             |
       v            v             v
   Delivery     Notification   Analytics /
   Service       Service      Search Indexer
       |
       +----------------------+
       |                      |
       v                      v
 Message Database         Redis
 (Cassandra/ScyllaDB)     (Presence/Registry)

Media Service ----------------> Object Storage
                               (S3 / Azure Blob)
Metadata ---------------------> PostgreSQL
```

## 3.1 Responsibilities of each component

| Component | Responsibility |
|---|---|
| API Gateway | Handles REST requests, authentication and rate limiting |
| WebSocket Gateway | Maintains persistent client connections |
| Chat Service | Creates conversations and processes messages |
| Group Service | Manages group membership and permissions |
| Presence Service | Tracks online status and last seen |
| Message Service | Persists messages and manages message state |
| Kafka | Asynchronous event distribution |
| Delivery Service | Delivers messages to connected recipients |
| Notification Service | Sends push notifications |
| Media Service | Handles media upload/download |
| Redis | Stores ephemeral and frequently accessed state |
| Cassandra/ScyllaDB | Stores high-volume message history |
| PostgreSQL | Stores users, conversations and membership metadata |

One important architectural decision:

**WebSocket Gateway and Chat Service should be separate.**

The WebSocket Gateway maintains long-lived connections. Chat Service handles business logic and message processing. They can therefore scale independently.

---

# 4. Database Design

We use:

- PostgreSQL for relational metadata.
- Cassandra/ScyllaDB for messages.
- Redis for ephemeral information.
- Object storage for media files.

## 4.1 Entity relationship diagram

![Messaging system database entity relationship diagram](https://media.geeksforgeeks.org/wp-content/uploads/20240508124134/DB_design.png)

Core entities:

1. User
2. Conversation
3. ConversationMember
4. Message
5. MessageReceipt
6. Device
7. Attachment

### Entity relationships

```text
User
 |
 | 1
 |
 | N
ConversationMember
 |
 | N
 |
 | 1
Conversation
 |
 | 1
 |
 | N
Message
 |
 | 1
 |
 | N
MessageReceipt

Additional relationships:

User 1 -------- N Device
Message 1 ------ N Attachment
```

## 4.2 User table

Stores user information.

**Table: `users`**

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| username | VARCHAR | Username |
| phone_number | VARCHAR | Unique phone number |
| email | VARCHAR | Email |
| profile_picture | VARCHAR | Profile image URL |
| created_at | TIMESTAMP | Registration time |

```sql
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(100),
    phone_number VARCHAR(20) UNIQUE,
    email VARCHAR(255),
    profile_picture TEXT,
    created_at TIMESTAMP
);
```

## 4.3 Conversation table

A conversation represents a chat between users. It can be `ONE_TO_ONE` or `GROUP`.

**Table: `conversations`**

| Column | Type | Description |
|---|---|---|
| id | UUID | Conversation ID |
| type | VARCHAR | ONE_TO_ONE / GROUP |
| name | VARCHAR | Group name |
| created_by | UUID | Creator |
| created_at | TIMESTAMP | Creation time |
| last_message_id | UUID | Latest message reference |

```sql
CREATE TABLE conversations (
    id UUID PRIMARY KEY,
    type VARCHAR(20),
    name VARCHAR(255),
    created_by UUID,
    created_at TIMESTAMP,
    last_message_id UUID
);
```

For a one-to-one chat between A and B, avoid creating two conversations for the same pair:

```text
A -> B
B -> A
```

Both should resolve to the same conversation.

One approach is to maintain a canonical pair key:

```text
min(userA, userB) + max(userA, userB)
```

Store it with a unique constraint for one-to-one conversations:

```sql
UNIQUE (participant_low, participant_high)
```

The values are normalized so the order of users does not matter.

## 4.4 ConversationMember table

A conversation can contain multiple users. We need to know which users belong to which conversations.

**Table: `conversation_members`**

| Column | Type | Description |
|---|---|---|
| conversation_id | UUID | Conversation |
| user_id | UUID | Member |
| role | VARCHAR | ADMIN / MEMBER |
| joined_at | TIMESTAMP | Joining time |
| left_at | TIMESTAMP | Leaving time |
| last_read_message_id | UUID | Last read message |

```sql
CREATE TABLE conversation_members (
    conversation_id UUID,
    user_id UUID,
    role VARCHAR(20),
    joined_at TIMESTAMP,
    left_at TIMESTAMP,
    last_read_message_id UUID,
    PRIMARY KEY (conversation_id, user_id)
);
```

This table answers:

- Which conversations belong to a user?
- Who are the members of a group?
- Who is the group admin?
- When did a user join?
- Has the user left the group?

## 4.5 Message table

Messages are the most important entity.

For a large-scale chat application, we should not necessarily use a relational database for all message data.

Cassandra or ScyllaDB is a good option because messages are typically written and queried by conversation and time.

| Column | Type | Description |
|---|---|---|
| conversation_id | UUID | Partition key |
| message_id | TIMEUUID | Message ID |
| sender_id | UUID | Sender |
| content | TEXT | Message |
| message_type | VARCHAR | TEXT / IMAGE / VIDEO |
| created_at | TIMESTAMP | Creation time |
| sequence_number | BIGINT | Conversation sequence |
| client_message_id | UUID | Client-generated idempotency ID |

Example Cassandra table:

```sql
CREATE TABLE messages (
    conversation_id UUID,
    message_id TIMEUUID,
    sender_id UUID,
    client_message_id UUID,
    content TEXT,
    message_type TEXT,
    sequence_number BIGINT,
    created_at TIMESTAMP,
    PRIMARY KEY (
        (conversation_id),
        message_id
    )
) WITH CLUSTERING ORDER BY (
    message_id DESC
);
```

Here:

- `conversation_id` is the partition key.
- `message_id` is the clustering key.
- Messages within a conversation are stored together.
- Recent messages can be retrieved efficiently.

For production, consider partition bucketing by time or sequence to prevent extremely large conversations from creating oversized partitions.

**Important:** A timestamp or UUID alone does not guarantee strict ordering across distributed servers. Conversation sequence allocation is discussed later.

## 4.6 MessageReceipt table

We need to maintain delivery and read information.

For a one-to-one message:

```text
Message M1

Sent       = Yes
Delivered  = Yes
Read       = Yes
```

For a group:

```text
Message M1

B = Delivered
C = Delivered
D = Read
```

Conceptual schema:

| Column | Type | Description |
|---|---|---|
| message_id | UUID | Message |
| recipient_id | UUID | Recipient |
| delivered_at | TIMESTAMP | Delivery time |
| read_at | TIMESTAMP | Read time |

```sql
CREATE TABLE message_receipts (
    message_id UUID,
    recipient_id UUID,
    delivered_at TIMESTAMP,
    read_at TIMESTAMP,
    PRIMARY KEY (message_id, recipient_id)
);
```

At high scale, this can become expensive if we create one row for every recipient of every group message. Read cursors can reduce this overhead.

## 4.7 Device table

A user can have multiple connected devices.

```text
User A
  |
  |---- Mobile
  |
  |---- Desktop
  |
  |---- Web browser
```

**Table: `devices`**

| Column | Type | Description |
|---|---|---|
| id | UUID | Device ID |
| user_id | UUID | User |
| device_type | VARCHAR | ANDROID / IOS / WEB |
| push_token | TEXT | FCM/APNs token |
| last_active_at | TIMESTAMP | Last activity |

Useful for multi-device messaging, push notifications and device-specific delivery.

## 4.8 Attachment table

Media files should not be stored directly inside the message database. Store media in object storage.

| Column | Type | Description |
|---|---|---|
| id | UUID | Attachment ID |
| message_id | UUID | Associated message |
| storage_key | VARCHAR | Object storage key |
| media_type | VARCHAR | IMAGE / VIDEO / FILE |
| size_bytes | BIGINT | File size |
| content_hash | VARCHAR | Integrity verification |

The message stores an attachment reference.

---

# 5. Message Sending Flow

The most important flow is User A sending a message to User B.

Assume:

- A is online.
- B is online.
- A and B have an existing conversation.
- Both are connected to different WebSocket servers.

![WebSocket and Kafka message routing diagram](https://miro.medium.com/1%2AQXapdLYowHlUQ6a1LxMbKg.png)

## Step 1: Establish WebSocket connection

```text
User A -------- WebSocket Gateway 1

User B -------- WebSocket Gateway 2
```

WebSocket provides a persistent, bidirectional communication channel. Unlike HTTP, we do not need to establish a new connection for every message.

## Step 2: User A sends a message

The client sends:

```json
{
  "event": "SEND_MESSAGE",
  "conversationId": "C1",
  "clientMessageId": "CM101",
  "receiverId": "B",
  "message": "Hello B"
}
```

The `clientMessageId` is generated by the client.

Why? The server may persist a message but the acknowledgment may be lost. The client retries the request. Without an idempotency key, the recipient might receive the same message twice.

## Step 3: WebSocket Gateway validates the request

Gateway performs:

1. Authentication.
2. User identity extraction.
3. Payload validation.
4. Rate limiting.
5. Forwarding to Chat Service.

The server must not trust `senderId` supplied by the client. It should derive the sender identity from the authenticated WebSocket session.

## Step 4: Chat Service persists the message

Chat Service:

1. Validates conversation membership.
2. Checks whether `clientMessageId` was already processed.
3. Allocates a conversation sequence number.
4. Persists the message.
5. Creates the required delivery event.

Example persisted message:

```json
{
  "messageId": "M101",
  "conversationId": "C1",
  "senderId": "A",
  "content": "Hello B",
  "sequenceNumber": 101,
  "createdAt": "2026-12-27T20:00:00Z"
}
```

The server should acknowledge the sender only after durable persistence (or an equivalent durable commit protocol).

## Step 5: Publish MessageCreated event

After persistence, the system publishes an event to Kafka.

```json
{
  "eventId": "E101",
  "eventType": "MESSAGE_CREATED",
  "messageId": "M101",
  "conversationId": "C1",
  "senderId": "A",
  "sequenceNumber": 101
}
```

Kafka decouples message creation from delivery.

## Step 6: Delivery Service consumes the event

Delivery Service consumes `MESSAGE_CREATED` and determines:

- Who are the recipients?
- Which recipients are online?
- Which WebSocket Gateway owns their connections?
- Which recipients are offline?

For this example:

```text
User A -> Gateway 1
User B -> Gateway 2
```

## Step 7: Route the message to Gateway 2

Delivery Service looks up the connection registry, discovers that B is connected to Gateway 2, and forwards the message to Gateway 2.

Gateway 2 pushes the message through B's existing WebSocket connection.

## Step 8: Recipient acknowledges delivery

User B receives the message and sends:

```json
{
  "event": "MESSAGE_DELIVERED",
  "messageId": "M101",
  "deviceId": "D2"
}
```

The server records the delivery receipt. The delivery event can also be sent to User A.

## Step 9: Sender receives delivery confirmation

User A receives:

```json
{
  "event": "MESSAGE_DELIVERED",
  "messageId": "M101",
  "deliveredAt": "2026-12-27T20:00:02Z"
}
```

The UI changes from one tick to two ticks.

### Complete message flow

```text
User A
  |
  | SEND_MESSAGE
  v
WebSocket Gateway 1
  |
  v
Chat Service
  |
  | Persist message
  v
Message Database
  |
  | MESSAGE_CREATED
  v
Kafka
  |
  v
Delivery Service
  |
  | Find B's connection
  v
WebSocket Gateway 2
  |
  | Push message
  v
User B
  |
  | MESSAGE_DELIVERED
  v
WebSocket Gateway 2
  |
  v
Delivery Service
  |
  v
Receipt Storage
  |
  v
WebSocket Gateway 1
  |
  v
User A
```

---

# 6. WebSocket Gateway — Detailed Design

This component is responsible for maintaining active connections.

## 6.1 Why WebSocket instead of HTTP polling?

Traditional HTTP polling:

```text
Client -> Server: Any new message?
Server -> Client: No

Client -> Server: Any new message?
Server -> Client: No

Client -> Server: Any new message?
Server -> Client: Yes, message received.
```

Problems:

- Many unnecessary requests.
- Increased server load.
- Delayed delivery.
- More network overhead.

With WebSockets:

```text
Client <==================> Server
```

The connection remains open. The server can push a message immediately.

## 6.2 WebSocket Gateway responsibilities

- Establish WebSocket connections.
- Authenticate connections.
- Maintain user-to-connection mapping.
- Receive messages from clients.
- Push messages to clients.
- Handle heartbeat and connection failures.
- Route outbound messages.

## 6.3 Connection registry

Consider:

```text
Gateway 1:
  User A -> Connection 1
  User C -> Connection 2

Gateway 2:
  User B -> Connection 3
  User D -> Connection 4
```

Each gateway maintains its local connection map.

Example:

```java
ConcurrentHashMap<String, WebSocketSession> sessions;
```

But this map is local to one JVM. If Delivery Service runs on another pod, it cannot directly access this map.

We need a distributed connection registry.

Redis can maintain:

```text
user:A -> gateway:1
user:B -> gateway:2
user:C -> gateway:1
user:D -> gateway:2
```

A more complete mapping should include:

```text
userId
  -> gatewayId
      -> connectionId
          -> deviceId
```

A user can have several active devices.

## 6.4 Connection establishment flow

```text
Client
  |
  | WebSocket handshake + JWT
  v
Gateway 1
  |
  | Validate JWT
  | Register local session
  | Register connection in Redis
  v
Redis
```

Example Redis key:

```text
user:B:connections

[
  {
    "gatewayId": "gateway-2",
    "connectionId": "conn-123",
    "deviceId": "device-2"
  }
]
```

Use TTL and heartbeat renewal so stale connections eventually expire.

## 6.5 What happens when a Gateway crashes?

Suppose:

```text
User B -> Gateway 2
```

Gateway 2 crashes.

1. The WebSocket connection breaks.
2. The client detects disconnection.
3. The client reconnects.
4. Load balancer routes it to Gateway 3.
5. Gateway 3 authenticates the client.
6. Redis connection registration is updated.
7. Client requests messages missed during disconnection.

The client should use exponential backoff with jitter:

```text
1 second
2 seconds
4 seconds
8 seconds
16 seconds
```

This prevents millions of clients from reconnecting simultaneously after a widespread outage.

---

# 7. Online / Offline Presence

Presence means determining whether a user is online or offline.

We can implement this using Redis.

## 7.1 Presence information

```text
user:A -> ONLINE
user:B -> OFFLINE
user:C -> ONLINE
```

Redis key:

```text
presence:user:A = {
    status: ONLINE,
    lastSeen: timestamp
}
```

## 7.2 User comes online

1. User establishes a WebSocket connection.
2. Gateway authenticates the user.
3. Gateway registers the connection.
4. Presence Service updates Redis.
5. Presence event is published.

```json
{
  "eventType": "USER_ONLINE",
  "userId": "A"
}
```

## 7.3 User goes offline

When a WebSocket disconnects:

1. Remove that connection from the registry.
2. Check whether the user has any other active connections.
3. If no connections remain, mark the user offline.
4. Update last-seen timestamp.
5. Publish a presence event.

**Important:** Do not mark a user offline merely because one device disconnects.

```text
User A

Mobile -> Connected
Web    -> Connected
```

If the mobile connection disconnects, A is still online through the web connection.

Also, a gateway crash may not trigger a clean disconnect event. Therefore, heartbeat expiry and periodic reconciliation are necessary.

## 7.4 Why Redis?

Presence is:

- Frequently updated.
- Frequently read.
- Ephemeral.
- Suitable for TTL-based expiration.

We do not need to write every heartbeat to a relational database. We can persist last-seen information periodically or on meaningful state transitions.

---

# 8. Message Delivery Guarantees

There are three commonly discussed delivery guarantees.

| Guarantee | Meaning |
|---|---|
| At-most-once | Message may be lost, but is not retried |
| At-least-once | Message is retried until acknowledged; duplicates are possible |
| Exactly-once effect | Repeated processing produces one logical result |

In a distributed chat system, end-to-end exactly-once delivery is difficult.

A practical design is:

- At-least-once transport.
- Idempotent message creation.
- Idempotent delivery processing.
- Client-side deduplication.

## 8.1 Problem: Duplicate message

```text
A sends M1
   |
   v
Server persists M1
   |
   v
Server sends ACK
   |
   X Network failure
```

A does not receive the ACK and retries:

```text
A retries M1
   |
   v
Server persists M1 again
```

Now B might receive two messages.

## 8.2 Solution: Idempotency key

The client generates a unique identifier:

```json
{
  "clientMessageId": "CM101",
  "conversationId": "C1",
  "content": "Hello"
}
```

The backend maintains uniqueness for:

```text
(sender_id, conversation_id, client_message_id)
```

When a duplicate request arrives:

```text
IF message already exists:
    Return existing messageId
ELSE:
    Create new message
```

The same logical message is not created twice.

For high-volume systems, the uniqueness constraint and message persistence must be designed together; a separate Redis check followed by an insert is not sufficient to prevent races.

## 8.3 Transactional Outbox Pattern

There is another important problem.

Suppose:

```text
1. Save message in DB
2. Publish event to Kafka
```

What if the application crashes between these two steps?

```text
DB: Message saved successfully
Kafka: Event not published
```

The message exists, but Delivery Service never learns about it.

This is the dual-write problem.

### Solution: Transactional Outbox

Store the message and an outbox event in the same database transaction.

Conceptually:

```sql
BEGIN;

INSERT INTO messages (...);

INSERT INTO outbox_events (
    event_id,
    event_type,
    aggregate_id,
    payload
);

COMMIT;
```

A separate Outbox Publisher reads unpublished events and publishes them to Kafka.

After successful publication, it marks them as published.

```text
Chat Service
    |
    v
Database Transaction
    |
    |---- messages
    |
    |---- outbox_events
               |
               v
        Outbox Publisher
               |
               v
             Kafka
               |
               v
         Delivery Service
```

Even if the publisher crashes after publishing but before marking the event as published, it may publish the event again. Therefore, Kafka consumers must also be idempotent.

For Cassandra, where cross-table atomic transactions are limited, we need an equivalent durable event strategy, such as a carefully designed log or CDC-based approach. We should not assume the PostgreSQL outbox transaction automatically applies to Cassandra.

---

# 9. Message Ordering

Suppose User A sends three messages:

```text
M1: Hello
M2: How are you?
M3: Are you there?
```

Expected order:

```text
M1
M2
M3
```

But distributed processing may produce:

```text
M2
M1
M3
```

Reasons:

- Multiple application instances.
- Concurrent requests.
- Kafka consumers.
- Network delays.
- Different processing times.

## 9.1 Solution: Conversation sequence number

Each conversation maintains a monotonically increasing sequence number.

```text
Conversation C1

M1 -> Sequence 101
M2 -> Sequence 102
M3 -> Sequence 103
```

We can allocate the sequence number using a per-conversation sequencer or atomic counter.

For example:

```text
conversation:C1:sequence = 100
```

When a new message arrives:

```text
INCR conversation:C1:sequence
```

The returned value is assigned to the message.

However, we must carefully consider atomicity between sequence allocation and message persistence.

A sequence allocation followed by a failed database write can create gaps. Gaps are acceptable if the protocol handles them, but sequence numbers should not be mistaken for proof that every earlier message has been delivered.

For strict ordering, serialize message acceptance for a conversation through a partitioned processing stream.

## 9.2 Kafka partitioning

Kafka guarantees ordering within a partition, not across partitions.

Therefore, use:

```text
Kafka message key = conversationId
```

Example:

```text
C1 -> Partition 1
C2 -> Partition 2
C3 -> Partition 3
C1 -> Partition 1
C2 -> Partition 2
```

Messages for C1 are processed in partition order.

This works as long as the producer sends messages in the intended sequence and consumers process the partition sequentially.

## 9.3 What about concurrent messages?

Suppose A and B send messages to the same conversation at nearly the same time:

```text
A sends M1
B sends M2
```

There is no universally correct real-world order because both requests are concurrent.

The system needs to define an acceptance order.

A sequencer or partition leader assigns:

```text
M1 -> 101
M2 -> 102
```

Every client displays messages based on the assigned sequence.

This gives a consistent conversation order.

---

# 10. Offline Message Handling

Consider:

```text
A is ONLINE
B is OFFLINE
```

A sends a message to B.

We cannot deliver it through WebSocket because B has no active connection.

**The message must already be persisted independently of B's online status.**

## 10.1 Offline message flow

```text
User A
  |
  | Send M1
  v
Chat Service
  |
  | Persist M1
  v
Message DB
  |
  v
Kafka
  |
  v
Delivery Service
  |
  | Check B's presence
  |
  | B is OFFLINE
  v
Pending Delivery State
  |
  | Wait for B to reconnect
  v
User B
```

We can maintain a pending delivery index.

Conceptually:

```text
recipient_id = B
conversation_id = C1
last_delivered_sequence = 100
```

When B reconnects, query messages after its last delivered sequence.

## 10.2 Reconnection flow

Suppose B last received sequence 100. While offline, A sent M101, M102 and M103.

When B reconnects:

```json
{
  "event": "SYNC_MESSAGES",
  "conversationId": "C1",
  "lastReceivedSequence": 100
}
```

Server queries:

```sql
SELECT *
FROM messages
WHERE conversation_id = 'C1'
AND sequence_number > 100
ORDER BY sequence_number ASC;
```

B receives M101, M102, M103.

After receiving and acknowledging these messages, the server advances the device's delivery cursor.

For a multi-device user, delivery cursors should be tracked per device if each device must independently synchronize its history.

## 10.3 Why not keep all offline messages in Kafka?

Kafka is a transport and event-streaming system, not the primary long-term message history database.

A recipient may stay offline for several months. We want message history to remain available independently of Kafka retention.

Therefore:

- Cassandra/ScyllaDB stores messages.
- Kafka distributes message events.
- Redis stores online connection state.
- Delivery cursors track synchronization progress.

---

# 11. Read Receipts and Delivery Receipts

We need to distinguish two concepts.

| State | Meaning |
|---|---|
| SENT | Message successfully persisted by the server |
| DELIVERED | Recipient's device acknowledged receiving it |
| READ | Recipient acknowledged that the message was read |

## 11.1 Sent receipt

The sender sends a message. Chat Service persists it. The server acknowledges:

```json
{
  "event": "MESSAGE_SENT",
  "messageId": "M101"
}
```

## 11.2 Delivered receipt

Recipient's device receives the message and acknowledges it:

```json
{
  "event": "MESSAGE_DELIVERED",
  "messageId": "M101"
}
```

## 11.3 Read receipt

Recipient opens the conversation. The client sends:

```json
{
  "event": "MESSAGE_READ",
  "conversationId": "C1",
  "lastReadSequence": 103
}
```

The backend updates:

```text
User B
Conversation C1
Last read sequence = 103
```

Now all messages up to sequence 103 can be considered read by B.

## 11.4 Optimization: Read cursor

Instead of storing one read receipt for every message, maintain:

```text
conversation_id
user_id
last_read_sequence
```

Example:

| User | Conversation | Last read sequence |
|---|---|---:|
| A | C1 | 105 |
| B | C1 | 103 |
| C | C1 | 100 |

For a message at sequence 102, A, B and C have read it.

For sequence 104, only A has read it.

This model works for contiguous reading progress. If a product needs arbitrary individual-message read states, additional receipt records are required.

---

# 12. Group Chat Architecture

Suppose:

```text
Group G1

A
B
C
D
E
```

A sends:

```text
Hello everyone!
```

The message must be delivered to B, C, D and E.

There are two major approaches.

## 12.1 Fan-out on write

When a message is created, the system distributes it to all group members.

```text
               Message M1
                   |
                   v
              Delivery Service
                   |
       +-----------+-----------+
       |           |           |
       v           v           v
       B           C           D
                   |
                   v
                   E
```

The system retrieves group membership and creates delivery work for each recipient.

Advantages:

- Fast message retrieval.
- Easy to deliver in real time.
- Recipient inboxes can be updated in advance.

Disadvantages:

- Expensive for large groups.
- One message creates N delivery operations.
- High write amplification.

## 12.2 Fan-out on read

Instead of copying the message into each recipient's inbox, store it once in the group conversation.

When a member opens the conversation, fetch messages from the group message store.

```text
Group G1
   |
   v
Message M1
   |
   +---- B reads
   |
   +---- C reads
   |
   +---- D reads
   |
   +---- E reads
```

Advantages:

- One message write.
- Less storage duplication.
- Better for very large groups.

Disadvantages:

- More work during reads.
- Offline synchronization needs careful cursor management.

## 12.3 Hybrid approach

A practical chat system can combine both.

| Group type | Strategy |
|---|---|
| Small groups | Fan-out on write |
| Large groups | Fan-out on read |

For small groups, eagerly route messages to connected members.

For large groups, store the message once and let members synchronize using their individual cursors.

The exact threshold depends on traffic, group size, and latency requirements.

## 12.4 Group message flow

Suppose A sends a message to G1.

1. Chat Service validates A's membership.
2. Message is persisted once in the group conversation.
3. `MESSAGE_CREATED` event is published.
4. Delivery Service gets the recipient set.
5. It filters out the sender and members who are no longer eligible.
6. It routes messages to connected members.
7. Offline members synchronize later.
8. Delivery/read cursors are updated.

Membership changes need defined semantics. For example, if D joins after M1 was sent, should D see M1? Usually, no. Membership history or a join sequence boundary helps enforce this.

---

# 13. Media Sharing Architecture

We should not send large files directly through Kafka or store binary content inside the message database. Use object storage.

![Pre-signed URL upload flow](https://www.showoffer.io/images/system-design/handling-large-blobs/handling-large-blobs-upload-flow.png)

## 13.1 Upload flow

Suppose A wants to send an image to B.

### Step 1: Request upload URL

Client sends:

```http
POST /media/upload-url
```

Request:

```json
{
  "fileName": "image.jpg",
  "contentType": "image/jpeg",
  "size": 2000000
}
```

### Step 2: Media Service generates pre-signed URL

Media Service creates a temporary upload URL for object storage.

Example response:

```json
{
  "uploadUrl": "https://storage.example.com/...",
  "attachmentId": "ATT101"
}
```

### Step 3: Client uploads directly to object storage

```text
Client
  |
  | PUT image
  v
Object Storage
```

The file does not pass through Chat Service. This reduces application-server bandwidth and memory consumption.

### Step 4: Client sends message

After upload succeeds:

```json
{
  "event": "SEND_MESSAGE",
  "conversationId": "C1",
  "content": "Check this image",
  "attachments": [
    {
      "attachmentId": "ATT101"
    }
  ]
}
```

### Step 5: Backend validates and persists

Chat Service verifies the attachment ownership and upload status. It persists the message and attachment reference.

### Step 6: Recipient downloads

Recipient gets a download URL, usually via an authorized API or temporary pre-signed URL.

Security considerations:

- File type validation.
- File size limits.
- Malware scanning.
- Access control.
- Encryption at rest.
- Expiring download URLs.

---

# 14. API Design

## 14.1 User APIs

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/users/register` | Register user |
| POST | `/users/login` | Login |
| GET | `/users/{id}` | Get user details |
| GET | `/users/{id}/presence` | Get presence |

## 14.2 Conversation APIs

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/conversations` | Create conversation |
| GET | `/conversations` | List user's conversations |
| GET | `/conversations/{id}` | Conversation details |
| POST | `/conversations/{id}/members` | Add members |
| DELETE | `/conversations/{id}/members/{userId}` | Remove member |

## 14.3 Message APIs

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/conversations/{id}/messages` | Send message |
| GET | `/conversations/{id}/messages` | Fetch history |
| POST | `/messages/{id}/read` | Mark read |
| GET | `/messages/{id}` | Fetch message |

For real-time applications, sending and receiving messages should generally use WebSocket events. REST endpoints remain useful for history, synchronization, and administrative operations.

## 14.4 WebSocket event contract

| Event | Direction | Purpose |
|---|---|---|
| SEND_MESSAGE | Client → Server | Send a message |
| MESSAGE_SENT | Server → Client | Persistence acknowledgment |
| MESSAGE_RECEIVED | Server → Client | Incoming message |
| MESSAGE_DELIVERED | Client → Server | Delivery acknowledgment |
| MESSAGE_READ | Client → Server | Read acknowledgment |
| TYPING_START | Client → Server | Start typing |
| TYPING_STOP | Client → Server | Stop typing |
| USER_ONLINE | Server → Client | Presence update |
| USER_OFFLINE | Server → Client | Presence update |
| SYNC_MESSAGES | Client → Server | Request missed messages |

Example:

```json
{
  "event": "SEND_MESSAGE",
  "requestId": "REQ101",
  "payload": {
    "conversationId": "C1",
    "clientMessageId": "CM101",
    "content": "Hello"
  }
}
```

All events should have a versioned contract so clients and servers can evolve independently.

---

# 15. Kafka Architecture — Detailed Design

Kafka is useful because multiple downstream components need to react to message events.

After a message is created:

- Delivery Service delivers it.
- Notification Service sends push notifications.
- Analytics Service records usage metrics.
- Search Indexer updates search indexes.
- Unread Counter Service updates unread counts.

We do not want Chat Service to synchronously invoke all these services.

## 15.1 Kafka topics

| Topic | Producer | Consumer | Purpose |
|---|---|---|---|
| `message-created` | Chat Service | Delivery Service | Deliver messages |
| `message-delivered` | Delivery Service | Receipt Service | Update delivery status |
| `message-read` | Read Service | Receipt Service | Update read status |
| `presence-events` | Presence Service | Other services | Presence updates |
| `notification-events` | Delivery Service | Notification Service | Push notifications |
| `group-events` | Group Service | Delivery Service | Membership changes |

## 15.2 Kafka partition strategy

For the `message-created` topic:

```text
Message key = conversationId
```

Example:

```text
C1 -> Partition 0
C2 -> Partition 1
C3 -> Partition 2
C1 -> Partition 0
C2 -> Partition 1
```

This maintains conversation-level ordering.

However, a very large group or extremely active conversation can become a hot partition. Adding more partitions does not split the same key across multiple partitions.

We can use dedicated processing or alternative fan-out strategies for such conversations.

## 15.3 Consumer groups

Different consumer groups can have different responsibilities:

```text
message-created
      |
      v
   Kafka
      |
      +----------------------+
      |                      |
      v                      v
Delivery Consumer       Analytics Consumer
Group                    Group
      |                      |
      v                      v
Delivery Service         Analytics Service
```

Each consumer group receives its own copy of the event stream.

```text
Consumer Group 1 -> Delivery
Consumer Group 2 -> Analytics
Consumer Group 3 -> Search Indexer
```

Within one consumer group, partitions are distributed among its consumers. This allows each responsibility to scale independently.

## 15.4 Handling consumer failure

Suppose Delivery Consumer crashes while processing a message.

Kafka will eventually rebalance partitions. Another consumer takes over.

However, the message might already have been delivered before the crash. The new consumer could process it again.

Therefore, Delivery Service must deduplicate using `eventId` or a combination of `messageId` and recipient identity.

---

# 16. Scaling the System

Assume the application grows from 10 million to 100 million daily active users.

## 16.1 WebSocket Gateway scaling

WebSocket connections are long-lived. We can horizontally scale gateways.

```text
              Load Balancer
                   |
       +-----------+-----------+
       |           |           |
       v           v           v
   Gateway 1   Gateway 2   Gateway 3
       |           |           |
       v           v           v
    Clients     Clients     Clients
```

Each gateway maintains its own local connection map. Redis maintains the distributed connection registry.

Monitor:

- Active connections per gateway.
- CPU and memory.
- Network throughput.
- Connection establishment rate.
- Heartbeat failures.
- Outbound message queue size.

## 16.2 Message database scaling

For message storage, Cassandra/ScyllaDB is a suitable choice.

Reasons:

- High write throughput.
- Horizontal scaling.
- Replication.
- Efficient partition-based reads.
- Tunable consistency.

Our original partition key was:

```text
conversation_id
```

However, a very active conversation may generate millions of messages. A single partition could become too large.

### Solution: Time bucketing

Instead of:

```text
Partition key = conversation_id
```

Use:

```text
Partition key = (conversation_id, month)
```

Example:

```text
(C1, 2026-10)
(C1, 2026-11)
(C1, 2026-12)
```

Now messages are distributed across time-based partitions.

The application queries the relevant time buckets to retrieve message history.

We can also use fixed-size sequence buckets instead of monthly buckets, depending on traffic distribution.

## 16.3 Redis scaling

Redis stores:

- Presence.
- Connection registry.
- Short-lived session information.
- Typing indicators.
- Frequently accessed metadata.

We can use Redis Cluster to distribute keys across multiple nodes.

Connection registry updates must be designed carefully when a user is connected to multiple gateways or devices.

## 16.4 Kafka scaling

Kafka partitions allow consumers to process events in parallel.

Suppose:

```text
Topic: message-created

Partitions: 48

Consumers: 12
```

Each consumer can process approximately four partitions if the distribution is even.

If we increase consumers to 48, each consumer can process one partition.

If we increase consumers to 60, 12 consumers will remain idle for this topic because there are only 48 partitions.

Also, increasing partitions can change key-to-partition mapping for future records. If strict historical ordering is critical, partition-count changes need careful planning.

## 16.5 Database selection

| Data | Technology | Reason |
|---|---|---|
| User profiles | PostgreSQL | Relational data |
| Conversation metadata | PostgreSQL | Transactions and relationships |
| Group membership | PostgreSQL | Relational consistency |
| Message history | Cassandra / ScyllaDB | High-volume writes |
| Presence | Redis | Fast ephemeral state |
| Connection registry | Redis | Distributed lookup |
| Message events | Kafka | Asynchronous processing |
| Media | S3 / Azure Blob | Object storage |
| Message search | Elasticsearch / OpenSearch | Full-text search |

---

# 17. Unread Message Count

Suppose:

```text
Conversation C1

A sends M1
A sends M2
A sends M3

B has not read any messages.
```

Unread count for B = 3.

## Approach 1: Calculate dynamically

Whenever the user opens the conversation:

```sql
SELECT COUNT(*)
FROM messages
WHERE conversation_id = 'C1'
AND sequence_number > 100;
```

Here 100 is B's last read sequence.

Advantages:

- No additional counter maintenance.
- Read state is the source of truth.

Disadvantages:

- Expensive for very active conversations.
- Repeated counting can create substantial database load.

## Approach 2: Maintain an unread counter

Maintain:

```text
user_id
conversation_id
unread_count
```

Whenever a new message is sent:

```text
unread_count = unread_count + 1
```

When the user reads messages:

```text
unread_count = 0
```

However, duplicate events and concurrent updates must be handled correctly.

For example, if a message is processed twice, the unread counter must not increment twice.

A better design is to use idempotent event processing and update the counter based on the read cursor and unique message processing state.

For extremely active conversations, counters may be maintained asynchronously and treated as eventually consistent.

---

# 18. Typing Indicators

Typing indicators are temporary events.

```text
A is typing...
```

We do not need to persist these events in the message database.

### Flow

1. A starts typing.
2. Client sends `TYPING_START`.
3. WebSocket Gateway forwards the event.
4. The system routes it to the recipient's gateway.
5. B receives the event.
6. A sends `TYPING_STOP` or the indicator expires.

Use Redis with a short TTL:

```text
typing:C1:A = true
TTL = 5 seconds
```

If A crashes or loses connectivity, the typing indicator automatically expires.

Throttle typing events rather than publishing one event for every keystroke.

---

# 19. Security Architecture

Chat applications contain private user communication, so security is essential.

## 19.1 Authentication

Use JWT or an equivalent session-based authentication mechanism.

During WebSocket handshake:

```text
Client -> Gateway

Authorization: Bearer <token>
```

Gateway validates the token and associates the authenticated user with the session.

## 19.2 Authorization

Every message request should verify:

```text
Is sender a member of this conversation?
```

For groups:

```text
Is sender still an active member?
Does sender have permission to perform this operation?
```

Never rely on the client to enforce these rules.

## 19.3 Encryption

Two forms of encryption:

- TLS for communication between clients and servers.
- Encryption at rest for stored data.

For end-to-end encryption (E2EE), messages are encrypted on the sender's device and decrypted only on recipient devices.

This significantly changes the architecture:

- Server cannot read message plaintext.
- Key management becomes a client responsibility.
- Multi-device key synchronization becomes more complicated.
- Server-side message search and content moderation become limited.
- Push notifications must avoid exposing plaintext.

If we want WhatsApp-like privacy, E2EE needs to be treated as a first-class architectural requirement, not added as a simple encryption layer later.

---

# 20. Failure Scenarios and Their Solutions

| Failure scenario | Solution |
|---|---|
| WebSocket Gateway crashes | Client reconnects to another gateway |
| Recipient offline | Persist message and synchronize later |
| Kafka consumer crashes | Rebalance and reprocess |
| Duplicate message request | Idempotency key |
| Duplicate Kafka event | Idempotent consumer |
| DB write succeeds, Kafka publish fails | Transactional outbox or equivalent |
| Recipient disconnects during delivery | Retry/synchronize using delivery cursor |
| Redis unavailable | Degrade presence and recover connections through heartbeat/re-registration |
| Message DB unavailable | Do not acknowledge durable acceptance; retry or reject |
| Notification provider unavailable | Retry asynchronously with backoff |
| Out-of-order message arrival | Conversation sequence numbers and ordered processing |
| Gateway has stale connection mapping | TTL, heartbeat and reconciliation |
| Group membership changes during delivery | Membership versioning and explicit authorization rules |

## 20.1 Message persisted but delivery fails

```text
A sends M1
    |
    v
Message DB
    |
    | Persisted
    v
Kafka
    |
    v
Delivery Service
    |
    X Gateway unavailable
```

We should not delete the message. It is already persisted.

Delivery Service retries routing or allows the recipient to retrieve the message through synchronization when reconnecting.

This is why message persistence and message delivery should be separate concepts.

## 20.2 User has two devices

Suppose:

```text
User B

Mobile -> Gateway 1
Desktop -> Gateway 2
```

A sends a message.

Both devices may need to receive it.

The delivery service should route the message to all eligible device connections.

Distinguish:

- Message delivered to at least one device.
- Message delivered to every active device.
- Message read on at least one device.

These are different semantics.

For a WhatsApp-like user experience, read state can generally be synchronized across the user's devices, while delivery acknowledgments may be device-specific internally.

## 20.3 Sender sends a message during network failure

Suppose:

```text
A sends M1

Network breaks

A doesn't know whether M1 was saved.
```

The client should retain the outgoing message in a local pending queue.

When connectivity returns:

1. Retry using the same `clientMessageId`.
2. Server checks idempotency.
3. If already persisted, return the existing message.
4. Otherwise, persist it.
5. Update the client's pending message status.

This gives the user a reliable experience even with intermittent connectivity.

---

# 21. Important Design Trade-offs

| Decision | Choice | Reason |
|---|---|---|
| Real-time communication | WebSocket | Bidirectional persistent connection |
| Message processing | Kafka | Asynchronous decoupling |
| Message storage | Cassandra/ScyllaDB | High write throughput |
| Metadata storage | PostgreSQL | Relational consistency |
| Presence | Redis | Fast ephemeral state |
| Media | Object storage | Cost-efficient binary storage |
| Delivery | At-least-once + idempotency | Practical reliability |
| Ordering | Per-conversation sequence | Consistent message order |
| Group messaging | Hybrid fan-out | Balances write and read costs |
| Offline sync | Persistent history + cursors | Reliable reconnection |

---

# 22. Low-Level Design (LLD)

Translate the architecture into Java-oriented classes.

## 22.1 Core entities

```java
class User {
    private UUID id;
    private String username;
    private String phoneNumber;
    private List<Device> devices;
}

class Conversation {
    private UUID id;
    private ConversationType type;
    private String name;
    private UUID createdBy;
    private Instant createdAt;
}

enum ConversationType {
    ONE_TO_ONE,
    GROUP
}

class ConversationMember {
    private UUID conversationId;
    private UUID userId;
    private MemberRole role;
    private Instant joinedAt;
    private Instant leftAt;
}

enum MemberRole {
    ADMIN,
    MEMBER
}

class Message {
    private UUID id;
    private UUID conversationId;
    private UUID senderId;
    private UUID clientMessageId;
    private String content;
    private MessageType type;
    private long sequenceNumber;
    private Instant createdAt;
}

enum MessageType {
    TEXT,
    IMAGE,
    VIDEO,
    DOCUMENT
}

class MessageReceipt {
    private UUID messageId;
    private UUID recipientId;
    private Instant deliveredAt;
    private Instant readAt;
}
```

## 22.2 Service interfaces

```java
interface ChatService {

    Message sendMessage(
        UUID senderId,
        SendMessageRequest request
    );

    List<Message> getMessages(
        UUID conversationId,
        long afterSequence,
        int limit
    );
}
```

```java
interface ConversationService {

    Conversation createConversation(
        UUID userId,
        CreateConversationRequest request
    );

    List<Conversation> getUserConversations(
        UUID userId
    );
}
```

```java
interface DeliveryService {

    void deliverMessage(Message message);

    void acknowledgeDelivery(
        UUID messageId,
        UUID recipientId
    );

    void synchronizeMessages(
        UUID userId,
        UUID conversationId,
        long lastReceivedSequence
    );
}
```

```java
interface PresenceService {

    void userConnected(
        UUID userId,
        String connectionId
    );

    void userDisconnected(
        UUID userId,
        String connectionId
    );

    boolean isOnline(UUID userId);

    Instant getLastSeen(UUID userId);
}
```

## 22.3 Overall class relationship

```text
              ChatController
                    |
                    v
                ChatService
                    |
          +---------+----------+
          |         |          |
          v         v          v
     MessageRepo  GroupService  EventPublisher
          |                    |
          v                    v
     Message DB              Kafka
                               |
                               v
                         DeliveryService
                               |
                         +-----+-----+
                         |           |
                         v           v
                    Presence     WebSocket
                    Service      Gateway
                         |
                         v
                       Redis
```

Chat Service does not directly maintain WebSocket sessions. It publishes events, and Delivery Service handles actual routing.

---

# 23. End-to-End Architecture — Putting Everything Together

![WhatsApp high-level architecture reference](https://prepflix.co.in/assets/img/class-docs/class1-post/01_whatsapp_arch.png)

The complete flow:

1. **Connection establishment:** Client connects to WebSocket Gateway. Gateway authenticates the user and registers the connection in Redis.
2. **Message submission:** Sender submits a message using WebSocket with a unique client-generated idempotency key.
3. **Message persistence:** Chat Service validates membership, allocates sequence number and persists the message.
4. **Event publishing:** Message-created event is published to Kafka using a durable event publishing mechanism.
5. **Message routing:** Delivery Service identifies recipients and their active WebSocket gateways.
6. **Real-time delivery:** Gateway pushes the message to connected recipient devices.
7. **Offline synchronization:** Offline users retrieve missed messages using their last received sequence or delivery cursor.
8. **Receipt processing:** Delivery and read acknowledgments update receipt state and notify the sender.
9. **Additional processing:** Notification, analytics, search and unread-count consumers independently process relevant events.

---

# 24. Interviewer Follow-up Questions

| No. | Interview question | Important concept |
|---:|---|---|
| 1 | Why WebSocket instead of HTTP? | Persistent connections |
| 2 | How do you maintain 10 million connections? | Horizontal scaling |
| 3 | How does one WebSocket server communicate with another? | Redis registry, internal routing |
| 4 | How do you avoid duplicate messages? | Idempotency |
| 5 | How do you guarantee message ordering? | Sequence numbers, Kafka partitioning |
| 6 | What happens when a user is offline? | Message persistence, synchronization |
| 7 | Why Kafka? | Event-driven architecture |
| 8 | What if DB succeeds but Kafka fails? | Transactional outbox |
| 9 | How do you implement group messaging? | Fan-out on write/read |
| 10 | How do you track read receipts? | Read cursor |
| 11 | How do you support multiple devices? | Device-level connections |
| 12 | What happens when a WebSocket server crashes? | Reconnection |
| 13 | How do you partition message history? | Conversation ID and bucketing |
| 14 | How do you handle a group with millions of members? | Large-group fan-out |
| 15 | How do you implement typing indicators? | Redis TTL |
| 16 | How do you support end-to-end encryption? | Client-side encryption and key management |
| 17 | How do you maintain unread counts? | Counters and read cursors |
| 18 | How do you prevent duplicate Kafka processing? | Idempotent consumers |
| 19 | How do you handle hot conversations? | Partition and workload isolation |
| 20 | How do you recover missed messages after reconnection? | Cursor-based synchronization |

---

# 25. What to Prioritize in an Amazon System Design Interview

For a 45–60 minute interview, do not immediately jump into every component.

| Time | Discussion |
|---|---|
| 0–5 min | Requirements and scope |
| 5–10 min | Capacity estimation |
| 10–20 min | HLD and component responsibilities |
| 20–30 min | Message sending and delivery flow |
| 30–40 min | Database design, Kafka and ordering |
| 40–50 min | Offline users, group chat and failure scenarios |
| 50–60 min | Scaling, trade-offs and security |

Spend the most time understanding these five areas:

1. WebSocket Gateway and cross-server message routing.
2. Message persistence and the transactional outbox problem.
3. Message ordering and Kafka partitioning.
4. Offline message synchronization and delivery guarantees.
5. Group chat fan-out strategies.

These five areas demonstrate a strong understanding of distributed systems rather than simply knowing how to draw a chat application.

---

# 26. Suggested Order for Deeper Preparation

Take each component independently, including its database tables, APIs, events produced and consumed, and failure handling.

1. **WebSocket Gateway:** Connection lifecycle, heartbeats, Redis registry, cross-pod routing.
2. **Chat Service:** Message creation, idempotency, sequence allocation, persistence.
3. **Kafka architecture:** Topics, partitions, consumer groups, ordering, retries and DLQ.
4. **Delivery Service:** Online routing, offline queues, acknowledgments and retries.
5. **Group Chat Service:** Membership, fan-out on write/read and large groups.
6. **Message synchronization:** Read cursors, delivery cursors, unread counts and multi-device sync.
7. **Media Service:** Pre-signed URLs, object storage and secure downloads.

The most important next step is to deep dive into the **WebSocket Gateway**, because understanding how millions of clients connect to different application instances, and how those instances communicate with each other, makes the rest of the architecture much easier to understand.

---

## Diagram references

The following reference diagrams are embedded in this document:

1. [Real-time chat application architecture — Medium](https://codefarm0.medium.com/designing-a-real-time-chat-app-whatsapp-slack-bf17912356d7)
2. [Messaging database design — GeeksforGeeks](https://www.geeksforgeeks.org/dbms/how-to-design-a-database-for-messaging-systems/)
3. [WebSocket + Kafka chat server — Medium](https://lip17.medium.com/building-chat-server-with-kafka-2c988f74beb8)
4. [WhatsApp high-level architecture — Prepflix](https://prepflix.co.in/blogs/class-1-post-class.html)
5. [Pre-signed URL upload flow — ShowOffer](https://www.showoffer.io/learn/system-design/design-patterns/handling-large-blobs)
