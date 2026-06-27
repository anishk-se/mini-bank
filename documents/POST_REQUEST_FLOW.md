# POST Request Flow - Mini Bank Application

## Overview
This document explains the complete end-to-end flow of a POST request in the Mini Bank application using AKKA HTTP, event sourcing, and Cassandra persistence.

---

## Architecture Components

### System Layers

```
┌─────────────────────────────────────────────────────────────────┐
│                        HTTP Layer                               │
│                    (AKKA HTTP Server)                           │
│              Port 8080 - BankRouter                             │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Actor System Layer                            │
│    ┌──────────────────────────────────────────────────────┐   │
│    │  Bank Actor (Supervisor)                             │   │
│    │  - Routes CreateBankAccount commands                 │   │
│    │  - Manages individual account actors                 │   │
│    │  - Maintains map of account actor references         │   │
│    └──────────────┬───────────────────────────────────────┘   │
│                   │                                             │
│                   ▼                                             │
│    ┌──────────────────────────────────────────────────────┐   │
│    │  PersistentBankAccount Actor (per account)           │   │
│    │  - Handles account-specific operations               │   │
│    │  - Persists events to Cassandra                      │   │
│    │  - Maintains account state (balance, currency, etc)  │   │
│    └──────────────────────────────────────────────────────┘   │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Persistence Layer                             │
│         Event Sourcing via AKKA Persistence                     │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Database Layer                                │
│              Cassandra (via AKKA Cassandra Plugin)              │
│  - mini_bank_journal (events storage)                           │
│  - mini_bank_snapshot (snapshots storage)                       │
└─────────────────────────────────────────────────────────────────┘
```

---

## POST Request Flow - Creating a Bank Account

### Example POST Request
```bash
curl -X POST http://localhost:8080/bank-accounts \
  -H 'Content-Type: application/json' \
  -d '{"user":"john", "currency":"EUR", "balance": 1000.0}'
```

### Step-by-Step Flow

#### 1️⃣ HTTP Request Reception
**File**: `BankRouter.scala` (lines 49-70)

```
POST /bank-accounts
Content-Type: application/json
Body: {"user":"john", "currency":"EUR", "balance": 1000.0}
      ↓
```

**What happens:**
- AKKA HTTP server receives the POST request
- Request body is deserialized into `BankAccountCreationRequest` object
- Uses Circe for JSON serialization/deserialization

**Code Reference:**
```scala
case class BankAccountCreationRequest(user: String, currency: String, balance: Double)
```

---

#### 2️⃣ Request Validation
**File**: `BankRouter.scala` (lines 37-45) + `BankAccountCreationRequest.scala`

```
BankAccountCreationRequest
      ↓
validateRequest()
      ↓
Checks:
  ✓ user is not empty
  ✓ currency is not empty
  ✓ balance >= 0
  ✓ balance >= 0.01 (minimum amount)
      ↓
```

**What happens:**
- Each field is validated using type-class based validation
- If validation fails → Returns HTTP 400 Bad Request with error message
- If validation passes → Continues to command conversion

**Code Reference:**
```scala
private def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
  validateEntity(request) match {
    case Valid(_) => routeIfValid
    case Invalid(failures) =>
      complete(StatusCodes.BadRequest, FailureResponse(...))
  }
```

---

#### 3️⃣ Convert Request to Command
**File**: `BankAccountCreationRequest.scala` (lines 28-30)

```
BankAccountCreationRequest
      ↓
toCommand(replyTo)
      ↓
CreateBankAccount(
  user="john",
  currency="EUR",
  initialBalance=1000.0,
  replyTo=ActorRef[BankResponse]
)
      ↓
```

**What happens:**
- Request is converted into a `BankCommand` (specifically `CreateBankAccount`)
- A `replyTo` ActorRef is attached so the actor can send response back to HTTP layer

**Code Reference:**
```scala
case class CreateBankAccount(
  user: String,
  currency: String,
  initialBalance: Double,
  replyTo: ActorRef[BankResponse]
) extends BankCommand
```

---

#### 4️⃣ Send Command to Bank Actor
**File**: `BankRouter.scala` (lines 25-26)

```
CreateBankAccount command
      ↓
bank.ask(replyTo => request.toCommand(replyTo))
      ↓
Message sent to Bank Actor via Actor Ask pattern
      ↓
```

**What happens:**
- Uses AKKA's "ask" pattern to send message and wait for response
- `ask` returns a Future[BankResponse]
- Sets timeout of 15 seconds (line 23)

**Code Reference:**
```scala
private def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
  bank.ask(replyTo => request.toCommand(replyTo))
```

---

#### 5️⃣ Bank Actor Receives Command
**File**: `Bank.scala` (lines 33-65)

```
CreateBankAccount command arrives at Bank Actor
      ↓
commandHandler() is invoked
      ↓
Pattern match on CreateBankAccount
      ↓
```

**What happens:**
- Bank actor's `commandHandler` processes the command
- For CreateBankAccount, it:
  - Generates a new UUID for the account
  - Spawns a new PersistentBankAccount actor with that ID
  - Prepares to persist an event

**Code Reference:**
```scala
case createCommand @ CreateBankAccount(_, _, _, _) =>
  val id = UUID.randomUUID().toString
  val newBankAccount = context.spawn(PersistentBankAccount(id), id)
  Effect
    .persist(BankAccountCreatedByBankEvent(id))
    .thenReply(newBankAccount)(_ => createCommand)
```

---

#### 6️⃣ Persist Event to Journal
**File**: `Bank.scala` (lines 41-43)

```
BankAccountCreatedByBankEvent(id)
      ↓
Effect.persist(event)
      ↓
Event stored in Cassandra Journal
(mini_bank_journal keyspace)
      ↓
```

**What happens:**
- AKKA Persistence intercepts the persist call
- Event is serialized and stored in Cassandra's journal
- Journal is the source of truth for all state changes

**Cassandra Storage:**
```
Table: messages (in mini_bank_journal keyspace)
┌──────────────┬─────────────────────────────────────┐
│ persistence_id   │ sequence_nr │ event             │
├──────────────┼─────────────────────────────────────┤
│ bank         │ 1          │ BankAccountCreatedByBankEvent(id) │
└──────────────┴─────────────────────────────────────┘
```

---

#### 7️⃣ Update Bank Actor State
**File**: `Bank.scala` (lines 68-82)

```
BankAccountCreatedByBankEvent processed
      ↓
eventHandler() is invoked
      ↓
state.copy(state.accounts + (id -> account))
      ↓
Bank State Updated:
BankState(
  accounts = Map(
    "uuid-123" -> ActorRef[PersistentBankAccount]
  )
)
      ↓
```

**What happens:**
- Event handler updates internal state
- Adds the new account's ActorRef to the accounts map
- This map is used for future lookups (updates, retrievals)

---

#### 8️⃣ Forward Command to PersistentBankAccount
**File**: `Bank.scala` (line 43)

```
.thenReply(newBankAccount)(_ => createCommand)
      ↓
CreateBankAccount command forwarded to
the newly created PersistentBankAccount actor
      ↓
```

**What happens:**
- After persisting the event, forwards the original command to new actor
- Uses `thenReply` to chain the persistence with the forward

---

#### 9️⃣ PersistentBankAccount Receives Command
**File**: `PersistentBankAccount.scala` (lines 44-65)

```
CreateBankAccount command arrives
      ↓
commandHandler() processes it
      ↓
Validates data and prepares event
      ↓
```

**What happens:**
- PersistentBankAccount's commandHandler matches on CreateBankAccount
- Extracts the account ID from its current state
- Prepares a BankAccountCreatedEvent with full account details

**Code Reference:**
```scala
case CreateBankAccount(user, currency, initialBalance, bank) =>
  val id = state.id
  Effect
    .persist(BankAccountCreatedEvent(
      BankAccount(id, user, currency, initialBalance)
    ))
    .thenReply(bank)(_ => BankAccountCreatedResponse(id))
```

---

#### 🔟 Persist Account Event to Journal
**File**: `PersistentBankAccount.scala` (lines 54-64)

```
BankAccountCreatedEvent persisted
      ↓
Stored in Cassandra Journal
(mini_bank_journal keyspace, specific to this account ID)
      ↓
```

**What happens:**
- Event is persisted with account ID as persistence_id
- Each actor has its own event stream in Cassandra
- Full account details are stored for recovery

**Cassandra Storage:**
```
Table: messages (in mini_bank_journal keyspace)
┌──────────────────────────────┬────────────┬──────────────────────────┐
│ persistence_id               │ sequence_nr│ event                    │
├──────────────────────────────┼────────────┼──────────────────────────┤
│ uuid-123-4567-8901           │ 1          │ BankAccountCreatedEvent( │
│                              │            │   BankAccount(id, user,  │
│                              │            │   currency, balance)     │
│                              │            │ )                        │
└──────────────────────────────┴────────────┴──────────────────────────┘
```

---

#### 1️⃣1️⃣ Update Account State
**File**: `PersistentBankAccount.scala` (lines 83-89)

```
BankAccountCreatedEvent processed
      ↓
eventHandler() invoked
      ↓
BankAccount state updated:
{
  id: "uuid-123",
  user: "john",
  currency: "EUR",
  balance: 1000.0
}
      ↓
```

**What happens:**
- Event handler updates the account state
- Transitions from empty state to fully initialized account

---

#### 1️⃣2️⃣ Send Response Back
**File**: `PersistentBankAccount.scala` (line 65)

```
.thenReply(bank)(_ => BankAccountCreatedResponse(id))
      ↓
BankAccountCreatedResponse("uuid-123")
      ↓
Sent back to Bank Actor (replyTo ActorRef)
      ↓
```

**What happens:**
- After state update, sends response via the replyTo ActorRef
- Response is BankAccountCreatedResponse with the account ID

---

#### 1️⃣3️⃣ Response Bubbles Back to HTTP Layer
**File**: `BankRouter.scala` (lines 52-56)

```
BankResponse received from ask pattern
      ↓
onComplete() matches on Success(response)
      ↓
Case: BankAccountCreatedResponse(id)
      ↓
HTTP Response:
Status Code: 201 Created
Header: Location: /bank/{id}
Body: Empty
      ↓
```

**What happens:**
- The Future returned by ask completes
- onComplete handler matches on the response type
- Returns HTTP 201 Created status

**Code Reference:**
```scala
case Success(BankAccountCreatedResponse(id)) =>
  respondWithHeader(Location(s"/bank/$id")) {
    complete(StatusCodes.Created)
  }
```

---

#### 1️⃣4️⃣ HTTP Response Sent to Client
```
HTTP/1.1 201 Created
Location: /bank-accounts/uuid-123
      ↓
Client receives successful response
```

---

## Complete Request-Response Sequence Diagram

```
┌────────┐           ┌──────────────┐        ┌──────┐        ┌──────────────────┐        ┌──────────┐
│ Client │           │ AKKA HTTP    │        │ Bank │        │ PersistentBank   │        │Cassandra │
│        │           │ Server       │        │Actor │        │ Account Actor    │        │Database  │
└────┬───┘           └──────┬───────┘        └───┬──┘        └────────┬─────────┘        └────┬─────┘
     │                      │                    │                    │                      │
     │  POST /bank-accounts │                    │                    │                      │
     ├─────────────────────→│                    │                    │                      │
     │                      │                    │                    │                      │
     │                      │ Deserialize & Validate                  │                      │
     │                      │ (1)                │                    │                      │
     │                      │                    │                    │                      │
     │                      │ CreateBankAccount  │                    │                      │
     │                      ├───────────────────→│                    │                      │
     │                      │                    │                    │                      │
     │                      │                    │ Spawn new actor    │                      │
     │                      │                    │ & persist event    │                      │
     │                      │                    ├───────────────────────────────────────────→│
     │                      │                    │                    │  persist             │
     │                      │                    │                    │  (BankAccountCreatedByBankEvent)
     │                      │                    │                    │                      │
     │                      │                    │                    │◄──────────────────────┤
     │                      │                    │ Update state       │  (ack)               │
     │                      │                    │ & forward cmd      │                      │
     │                      │                    ├──────────────────────────→                 │
     │                      │                    │                    │ (CreateBankAccount)  │
     │                      │                    │                    │                      │
     │                      │                    │                    │ Persist event        │
     │                      │                    │                    ├─────────────────────→│
     │                      │                    │                    │ (BankAccountCreated) │
     │                      │                    │                    │                      │
     │                      │                    │                    │◄─────────────────────┤
     │                      │                    │                    │ (ack)                │
     │                      │                    │                    │ Update state         │
     │                      │                    │                    │ Send response        │
     │                      │                    │◄──────────────────────────┤               │
     │                      │                    │ (BankAccountCreatedResponse)             │
     │                      │◄───────────────────┤                    │                      │
     │                      │ (BankResponse)     │                    │                      │
     │                      │ (from ask pattern) │                    │                      │
     │                      │                    │                    │                      │
     │                      │ Match response     │                    │                      │
     │                      │ Generate HTTP resp │                    │                      │
     │◄─────────────────────┤                    │                    │                      │
     │ 201 Created          │                    │                    │                      │
     │ Location: /bank/{id} │                    │                    │                      │
     │                      │                    │                    │                      │
```

---

## Key Concepts Explained

### 1. AKKA Actors
- **Bank Actor**: Supervisor actor that manages all bank accounts
- **PersistentBankAccount Actor**: Individual actor per bank account
- Communication via messages (commands)
- Response via ActorRef (reply-to pattern)

### 2. Event Sourcing
```
Event Sourcing Pattern:
Command → Event → State Update

Instead of:
Bank Account {balance: 1000}
    ↓ (UPDATE)
Bank Account {balance: 1500}

We do:
Initial State: {balance: 1000}
    + Event: DepositReceived(500)
    = New State: {balance: 1500}

Benefits:
✓ Full audit trail (all events stored)
✓ Fault tolerance (can replay from events)
✓ Time travel (can reconstruct any past state)
```

### 3. AKKA Persistence
- Automatically handles event persistence
- Uses configured backend (Cassandra in this case)
- Handles journal (events) and snapshots (state snapshots)
- Recovery is automatic on actor restart

### 4. Ask Pattern (AskPattern)
```
ask() returns a Future[Response]

Sender asks question → Waits for reply → Gets Future
                          ↓
                    Actor processes
                    Sends response via replyTo
                          ↓
                    Future completes with response
```

### 5. Cassandra Persistence
- **Journal**: Immutable log of all events
- **Snapshots**: Periodic snapshots of actor state for faster recovery
- **Keyspaces**: `mini_bank_journal` and `mini_bank_snapshot`
- **Recovery**: On restart, actor replays events from journal to restore state

---

## Data Flow Summary

```
HTTP Request (JSON)
    ↓
HTTP Router (Deserialization & Validation)
    ↓
Command Creation (BankAccountCreationRequest → CreateBankAccount)
    ↓
Ask Pattern (Future-based communication)
    ↓
Bank Actor (Supervisor Logic)
    ├→ Spawn new PersistentBankAccount
    ├→ Persist BankAccountCreatedByBankEvent
    └→ Update internal state (accounts map)
    ↓
PersistentBankAccount Actor (Account Logic)
    ├→ Persist BankAccountCreatedEvent
    └→ Update account state
    ↓
Cassandra Persistence
    ├→ Store to Journal (Event storage)
    └→ Auto-managed Recovery
    ↓
Response Back Through Ask Pattern
    ↓
HTTP Response (JSON/Status Code)
    ↓
Client
```

---

## File Organization

```
src/main/scala/com/mini/bank/
├── app/
│   └── BankApp.scala           ← Application entry point & HTTP server setup
├── http/
│   ├── BankRouter.scala         ← HTTP route definitions & ask pattern
│   └── Validation.scala         ← Request validation logic
├── actors/
│   ├── Bank.scala               ← Supervisor actor (event sourcing)
│   └── PersistentBankAccount.scala  ← Per-account actor (event sourcing)
└── utility/
    ├── commands/
    │   └── BankCommand.scala    ← Command traits (CreateBankAccount, etc)
    ├── events/
    │   ├── BankEvent.scala      ← Bank-level events
    │   └── PersistentBankAccountEvent.scala ← Account-level events
    ├── requests/
    │   ├── BankAccountCreationRequest.scala
    │   └── BankAccountUpdateRequest.scala
    ├── responses/
    │   └── BankResponse.scala   ← Response traits
    └── states/
        ├── BankAccount.scala    ← Account state model
        └── BankState.scala      ← Bank supervisor state
```

---

## PUT Request Flow (Update Balance)

For context, a PUT request follows a similar pattern:

```
PUT /bank-accounts/{id}
Body: {"currency":"EUR", "amount": 500.0}
    ↓
Router looks up account ID in Bank state
    ↓
Sends UpdateBalance command to that account's actor
    ↓
Account validates balance won't go negative
    ↓
Persists BalanceUpdatedEvent
    ↓
Updates balance in state
    ↓
Returns updated account state
    ↓
HTTP response with new account details
```

---

## GET Request Flow (Retrieve Account)

```
GET /bank-accounts/{id}
    ↓
Router looks up account ID in Bank state
    ↓
Sends GetBankAccount command to that account's actor
    ↓
Actor returns current state (no event persisted)
    ↓
HTTP response with account details
```

---

## Error Handling

### Validation Errors
- **Before Command**: Returns 400 Bad Request
- **Errors**: Empty fields, negative balance, etc.

### Actor/Command Errors
- **During Processing**: Returns appropriate error response
- **Examples**: Account not found, insufficient balance

### Timeout Errors
- **Ask Timeout**: Returns 500 Internal Server Error
- **Timeout Value**: 15 seconds (configurable)

---

## Cassandra Database Queries

### View Created Account
```sql
USE mini_bank_journal;
SELECT * FROM messages WHERE persistence_id = 'uuid-123-xxx';
```

### View Bank Events
```sql
SELECT * FROM messages WHERE persistence_id = 'bank';
```

### Query Structure
```
persistence_id: Unique ID of actor (partition key)
sequence_nr: Event number within actor (1, 2, 3, ...)
event: Serialized event data
```

---

## Recovery Scenario

If the application crashes and restarts:

```
Application Restart
    ↓
Bank actor initializes
    ↓
AKKA Persistence loads events from journal
    ↓
Replays BankAccountCreatedByBankEvent(id1)
Replays BankAccountCreatedByBankEvent(id2)
    ↓
Recreates child actors for each account
    ↓
Each account actor replays its events
    ↓
Full state is reconstructed
    ↓
Ready to accept new requests
```

---

## Summary

The POST request flow demonstrates key architectural patterns:

1. **HTTP Layer**: Request reception and serialization
2. **Validation**: Request validation before processing
3. **Actor System**: Hierarchical actor model (Bank → PersistentBankAccount)
4. **Event Sourcing**: Commands produce events, events update state
5. **Persistence**: All events stored durably in Cassandra
6. **Ask Pattern**: Type-safe, future-based async communication
7. **State Management**: Multiple levels (HTTP state, Actor state, Cassandra state)
8. **Recovery**: Automatic state reconstruction from event journal

This architecture provides:
- ✅ Fault tolerance through event sourcing
- ✅ Auditability through event journal
- ✅ Scalability through actor model
- ✅ Durability through Cassandra persistence
- ✅ Type safety through Scala

