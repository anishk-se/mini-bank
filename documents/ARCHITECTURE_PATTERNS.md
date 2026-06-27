# Mini Bank - Architecture & Design Patterns

## Architecture Overview

### Layered Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        API Layer                                 │
│                  (HTTP Endpoints)                                │
│                                                                  │
│  POST   /bank-accounts      (Create account)                    │
│  GET    /bank-accounts/{id} (Get account)                       │
│  PUT    /bank-accounts/{id} (Update balance)                    │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Routing Layer                               │
│                  (BankRouter)                                    │
│                                                                  │
│  - Route matching                                               │
│  - Request deserialization (Circe)                              │
│  - Response serialization                                       │
│  - Error handling                                               │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Validation Layer                               │
│                  (Validation)                                    │
│                                                                  │
│  - Type-class based validation                                  │
│  - Field-level validation rules                                 │
│  - Error aggregation                                            │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Command Layer                                  │
│              (BankCommand & subclasses)                          │
│                                                                  │
│  - CreateBankAccount                                            │
│  - UpdateBalance                                                │
│  - GetBankAccount                                               │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Actor System Layer                             │
│                  (Actor Model)                                   │
│                                                                  │
│  ┌────────────────────────────────────────────────────────┐    │
│  │                   Bank Actor                            │    │
│  │         (Supervisor, Routes, State)                    │    │
│  │                                                         │    │
│  │  State: Map[String, ActorRef[BankCommand]]             │    │
│  │         (Maps account IDs to their actors)             │    │
│  └─────────────────┬──────────────────────────────────────┘    │
│                    │                                             │
│        ┌───────────┴───────────┬─────────────┐                 │
│        │                       │             │                 │
│        ▼                       ▼             ▼                 │
│  ┌──────────┐          ┌──────────┐   ┌──────────┐            │
│  │PersistentBankAccount  │...     │   │...       │            │
│  │Actor 1   │          │Actor 2  │   │Actor 3   │            │
│  └──────────┘          └──────────┘   └──────────┘            │
│  Each manages one account's state                               │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Event Sourcing Layer                            │
│              (AKKA Persistence)                                  │
│                                                                  │
│  Command → Persist Event → Update State → Reply                │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Persistence Layer                              │
│                   (Cassandra)                                    │
│                                                                  │
│  - Journal (Events)                                             │
│  - Snapshots (State snapshots)                                  │
│  - Keyspaces: mini_bank_journal, mini_bank_snapshot             │
└─────────────────────────────────────────────────────────────────┘
```

---

## Design Patterns Used

### 1. Actor Model Pattern

**Purpose**: Manage concurrent, stateful components safely

```scala
// Bank actor processes one message at a time
actor ! CreateBankAccount(...)
actor ! CreateBankAccount(...)  // Queued until first one finishes
actor ! GetBankAccount(...)     // Also queued

// No locks needed, no race conditions
// State is local to actor
```

**Benefits**:
- ✅ No shared mutable state
- ✅ Thread-safe by design
- ✅ Supervisor hierarchy for fault tolerance

---

### 2. Event Sourcing Pattern

**Purpose**: Store immutable facts instead of mutable state

```
Traditional OOP:
  Class BankAccount {
    balance: Double  // Mutable
  }

Event Sourcing:
  sealed trait BankAccountEvent
  case class AccountCreated(balance: Double) extends BankAccountEvent
  case class DepositReceived(amount: Double) extends BankAccountEvent
  
  // State is derived from events
  events.fold(initialState)(updateState)
```

**Benefits**:
- ✅ Complete audit trail
- ✅ Fault recovery (replay events)
- ✅ Time-travel debugging
- ✅ Event versioning for schema evolution

---

### 3. Command Query Responsibility Segregation (CQRS)

**Purpose**: Separate read and write logic

```
Commands (Write):
  - CreateBankAccount
  - UpdateBalance
  
Queries (Read):
  - GetBankAccount
  
Benefit: Can optimize each independently
```

**In your code:**
```scala
// Write (command path)
case CreateBankAccount(...) =>
  Effect.persist(BankAccountCreatedEvent(...))

// Read (query path)
case GetBankAccount(...) =>
  Effect.reply(replyTo)(GetBankAccountResponse(Some(state)))
  // No event persisted for reads
```

---

### 4. Ask Pattern (Request-Response)

**Purpose**: Type-safe, Future-based actor communication

```
Traditional callback style:
  actor ! (command, replyTo)
  // replyTo gets called when done

Ask pattern:
  val futureResponse = actor.ask(replyTo => command(replyTo))
  futureResponse.onComplete {
    case Success(response) => ...
    case Failure(ex) => ...
  }

Benefits:
  ✅ Type-safe (Scala compiler checks response type)
  ✅ Timeout safety (Future completes or fails)
  ✅ Better error handling
```

---

### 5. Supervisor Hierarchy Pattern

**Purpose**: Structured fault tolerance

```
ActorSystem
    │
    └── Bank (Supervisor)
        │
        ├── PersistentBankAccount(id1)
        ├── PersistentBankAccount(id2)
        └── PersistentBankAccount(id3)
        
If a child dies:
  Bank receives Terminated signal
  Can recreate child (with backoff strategy)
  
If Bank dies:
  ActorSystem handles it
  Can restart entire system
```

**In code:**
```scala
val newBankAccount = context.spawn(
  PersistentBankAccount(id),
  id
)

// Later, if child crashes:
.onPersistFailure(
  SupervisorStrategy.restartWithBackoff(
    minBackoff = 200.millis,
    maxBackoff = 5.seconds,
    randomFactor = 0.1
  )
)
```

---

### 6. Type-Class Pattern (Validation)

**Purpose**: Add behavior to types without modifying them

```scala
// Define behavior for a type
trait Required[A] extends (A => Boolean)
trait Minimum[A] extends ((A, Double) => Boolean)

// Provide instances
implicit val requiredString: Required[String] = _.nonEmpty
implicit val minimumDouble: Minimum[Double] = _ >= _

// Use in generic function
def validateRequired[A: Required](value: A, fieldName: String) =
  if (required(value)) value.validNel
  else EmptyField(fieldName).invalidNel

// Compiler finds implicit instances automatically
```

**Benefits**:
- ✅ Reusable validation logic
- ✅ Type-safe
- ✅ Extensible (can add more validators)

---

## Data Flow Patterns

### 1. Request-Response Flow

```
┌──────────────┐
│ HTTP Request │
└──────┬───────┘
       │
       ▼
┌──────────────────────────────┐
│ Deserialize & Validate       │
│ BankAccountCreationRequest   │
└──────┬───────────────────────┘
       │
       ├─ Validation fails? ──→ 400 Bad Request ─→ [End]
       │
       ├─ Validation OK
       │
       ▼
┌──────────────────────────────┐
│ Convert to Command           │
│ CreateBankAccount            │
└──────┬───────────────────────┘
       │
       ▼
┌──────────────────────────────┐
│ Send via ask() pattern       │
│ Returns Future[BankResponse] │
└──────┬───────────────────────┘
       │
       ▼
┌──────────────────────────────┐
│ Wait for Future completion   │
│ (with 15s timeout)           │
└──────┬───────────────────────┘
       │
       ├─ Timeout? ──→ 500 Internal Server Error ──→ [End]
       │
       ├─ Success?
       │
       ▼
┌──────────────────────────────┐
│ Match response type          │
│ Generate HTTP status & body  │
└──────┬───────────────────────┘
       │
       ▼
┌──────────────────────────────┐
│ HTTP Response                │
│ 201 Created + Location header│
└──────────────────────────────┘
```

---

### 2. Event Persistence Flow

```
┌────────────────────────┐
│ Command arrives        │
│ at Actor               │
└──────┬─────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ commandHandler()                       │
│ - Process command                      │
│ - Decide what happened                 │
│ - Prepare event                        │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ Effect.persist(event)                  │
│ Send to AKKA Persistence Plugin        │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ AKKA Persistence                       │
│ - Serialize event                      │
│ - Send to journal plugin               │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ Cassandra Driver                       │
│ - Store in Cassandra table             │
│ - Wait for acknowledgment              │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ Cassandra Journal Table                │
│ messages:                              │
│ ┌────────────────┬────┬──────────────┐ │
│ │persistence_id  │seq │event         │ │
│ ├────────────────┼────┼──────────────┤ │
│ │bank            │1   │BankAcct...   │ │
│ │bank            │2   │BankAcct...   │ │
│ │account-uuid-1  │1   │AcctCreated...│ │
│ └────────────────┴────┴──────────────┘ │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ ACK received                           │
│ Event is durable                       │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ eventHandler()                         │
│ - Process event                        │
│ - Update actor state                   │
│ - Return new state                     │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ State Updated                          │
│ Actor now reflects new state           │
└──────┬─────────────────────────────────┘
       │
       ▼
┌────────────────────────────────────────┐
│ Reply sent to caller                   │
└────────────────────────────────────────┘
```

---

### 3. Recovery Flow (After Restart)

```
┌─────────────────────────────────┐
│ Application starts              │
└────────┬────────────────────────┘
         │
         ▼
┌─────────────────────────────────┐
│ Bank Actor spawned              │
│ State: BankState(Map())         │
│ (empty)                         │
└────────┬────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────┐
│ AKKA Persistence: Check journal            │
│ "Any previous events for 'bank'?"          │
└────────┬────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────┐
│ Cassandra: Query events by persistence_id  │
│ persistence_id = 'bank'                     │
└────────┬────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────┐
│ Cassandra returns:                                   │
│ 1. BankAccountCreatedByBankEvent(id="uuid-1")       │
│ 2. BankAccountCreatedByBankEvent(id="uuid-2")       │
│ 3. BankAccountCreatedByBankEvent(id="uuid-3")       │
└────────┬───────────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────┐
│ Replay events (in order):                            │
│ eventHandler(emptyState, event1)                     │
│ ↓                                                    │
│ eventHandler(state1, event2)                         │
│ ↓                                                    │
│ eventHandler(state2, event3)                         │
└────────┬───────────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────┐
│ Final Bank State:                                    │
│ BankState(Map(                                       │
│   "uuid-1" -> ActorRef[PersistentBankAccount],      │
│   "uuid-2" -> ActorRef[PersistentBankAccount],      │
│   "uuid-3" -> ActorRef[PersistentBankAccount]       │
│ ))                                                   │
└────────┬───────────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────┐
│ For each account, same recovery happens              │
│ (PersistentBankAccount replays its events)           │
└────────┬───────────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────┐
│ Application fully recovered                          │
│ Ready for requests                                   │
│ As if it never crashed!                              │
└──────────────────────────────────────────────────────┘
```

---

## Concurrency Model

### Single-Threaded Actor

```
Bank Actor Mailbox:
┌───────────────────────────────────────────┐
│ CreateBankAccount(user="john", ...)       │  ← Currently processing
├───────────────────────────────────────────┤
│ CreateBankAccount(user="jane", ...)       │  ← Waiting
├───────────────────────────────────────────┤
│ GetBankAccount(id="uuid-1")               │  ← Waiting
├───────────────────────────────────────────┤
│ UpdateBalance(id="uuid-1", amount=500)    │  ← Waiting
└───────────────────────────────────────────┘

Processing order: FIFO
One message at a time
No race conditions
No locks needed
```

**Key Point**: Each actor processes messages sequentially. This eliminates most concurrency bugs.

---

### Multiple Actors Concurrency

```
┌──────────────────────────────────────┐
│ Bank Actor                           │
│ Processes: Account creation commands │
│ Spawns child actors                  │
└──────────────────────────────────────┘
        │
        ├─────────────────────┬──────────────────┐
        ▼                     ▼                  ▼
    Account-1            Account-2          Account-3
    (processing)         (processing)       (processing)
    (concurrently)       (concurrently)     (concurrently)

Multiple actors can run truly in parallel!
(On multi-core systems)
```

---

## Error Handling Patterns

### 1. Validation Errors (HTTP 400)

```
Request → Validation fails
  │
  ├─ Field is empty
  ├─ Balance is negative
  └─ Amount too small
  
  ↓
Return HTTP 400 Bad Request
```

**Code:**
```scala
private def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
  validateEntity(request) match {
    case Valid(_) => routeIfValid
    case Invalid(failures) =>
      complete(StatusCodes.BadRequest, FailureResponse(...))
  }
```

---

### 2. Business Logic Errors (HTTP 400)

```
Command → Processing fails
  │
  ├─ Account not found
  └─ Insufficient balance
  
  ↓
Return HTTP 400 Bad Request with reason
```

**Code:**
```scala
case UpdateBalance(_, _, amount, bank) =>
  val newBalance = state.balance + amount
  if (newBalance < 0)
    Effect.reply(bank)(
      BankAccountBalanceUpdatedResponse(
        Failure(new RuntimeException("Cannot withdraw more than available"))
      )
    )
```

---

### 3. System Errors (HTTP 500)

```
ask() times out (15 seconds) or other system error
  │
  ├─ Network issue
  ├─ Actor crashed (not restarted)
  └─ Cassandra unavailable
  
  ↓
Return HTTP 500 Internal Server Error
```

**Code:**
```scala
case Failure(ex) =>
  complete(
    StatusCodes.InternalServerError,
    FailureResponse(s"Failed to create account: ${ex.getMessage}")
  )
```

---

### 4. Actor Supervision/Restart

```
Actor throws exception during processing
  │
  ├─ Exception caught
  └─ Supervisor sees it
  
  ↓
Apply SupervisorStrategy:
  - Restart with exponential backoff
  - Min backoff: 200ms
  - Max backoff: 5s
  
  ↓
Actor restarts, recovers state from events
```

**Code:**
```scala
.onPersistFailure(
  SupervisorStrategy.restartWithBackoff(
    minBackoff = 200.millis,
    maxBackoff = 5.seconds,
    randomFactor = 0.1
  )
)
```

---

## Testing Patterns

### 1. Unit Testing Validation

```scala
"BankAccountCreationRequest validator" should {
  "accept valid request" in {
    val request = BankAccountCreationRequest("john", "EUR", 100.0)
    validate(request) should be valid
  }
  
  "reject empty user" in {
    val request = BankAccountCreationRequest("", "EUR", 100.0)
    validate(request) should be invalid
  }
}
```

### 2. Actor Testing

```scala
"Bank actor" should {
  "create account" in {
    val probe = createTestProbe[BankResponse]()
    bankActor ! CreateBankAccount("john", "EUR", 100.0, probe.ref)
    probe.expectMessageType[BankAccountCreatedResponse]
  }
}
```

### 3. Integration Testing

```scala
"POST /bank-accounts" should {
  "return 201 Created" in {
    val request = BankAccountCreationRequest("john", "EUR", 100.0)
    Post("/bank-accounts", request) ~> routes ~> check {
      status should be(StatusCodes.Created)
      header[Location].isDefined should be(true)
    }
  }
}
```

---

## Configuration

### Cassandra Configuration

**File**: `application.conf`

```
akka.persistence.cassandra {
  journal {
    keyspace = "mini_bank_journal"      # Where events stored
    keyspace-autocreate = true          # Auto-create if missing
    tables-autocreate = true            # Auto-create tables
    max-payload-bytes = 16777216        # Max event size: 16MB
  }
  
  snapshot {
    keyspace = "mini_bank_snapshot"     # Where snapshots stored
    keyspace-autocreate = true
    tables-autocreate = true
  }
  
  contact-points = ["127.0.0.1"]        # Cassandra host
  port = 9042                           # Cassandra port
}
```

---

## Performance Considerations

### 1. Actor Message Processing

```
Each actor:
- Processes ONE message at a time
- Messages queued in mailbox (fast in-memory queue)
- Processing should be fast (milliseconds)

Guideline:
  ✅ Quick operations: 1-10ms (database lookups, updates)
  ❌ Slow operations: 1+ second (external API calls, heavy computation)
     → Use futures for blocking operations
```

### 2. Event Sourcing Storage

```
Trade-off:
  ✓ Fast writes (append-only to journal)
  ✓ Recoverable (can replay)
  ✗ Storage grows over time (every event stored forever)
  
Solution: Snapshots
  - Periodically save state snapshot
  - Only replay recent events on recovery
  - Reduces recovery time
```

### 3. Cassandra Scalability

```
Single Cassandra node:
  ✓ Development/testing
  ✗ Production (no replication, single point of failure)
  
Multi-node cluster:
  ✓ Replication (fault tolerance)
  ✓ Partitioning (scalability)
  ✓ High availability
```

---

## Summary

Your Mini Bank application demonstrates:

1. **Clean Architecture**: Layered design (HTTP → Router → Actor → Persistence)
2. **Type Safety**: Scala's strong type system + type classes
3. **Event Sourcing**: Immutable event log instead of mutable state
4. **Concurrency**: Actor model for safe concurrent processing
5. **Fault Tolerance**: Supervision, recovery, backoff strategies
6. **Durability**: Cassandra persistence with journal + snapshots
7. **Request-Response**: Ask pattern for type-safe async communication

This is an excellent learning project for AKKA HTTP! 🚀

