# AKKA HTTP Quick Reference Guide - Mini Bank Project

## Table of Contents
1. [Core Concepts](#core-concepts)
2. [Code Flow with Line References](#code-flow-with-line-references)
3. [Key Classes & Their Roles](#key-classes--their-roles)
4. [How to Debug](#how-to-debug)
5. [Common Questions](#common-questions)

---

## Core Concepts

### What is Event Sourcing?
**Traditional Database:**
```
Account {id: 1, balance: 1000} 
  ↓ (UPDATE command)
Account {id: 1, balance: 1500}
  
Problem: Lost transaction history, hard to debug what happened
```

**Event Sourcing:**
```
Account {id: 1, balance: 0}
  + Event: AccountCreated(balance: 1000)
  = State: {balance: 1000}
  
  + Event: DepositReceived(500)
  = State: {balance: 1500}

Benefit: Can replay all events anytime to see complete history
```

### What is an Actor?
A lightweight thread-like entity that:
- ✅ Processes messages one at a time (sequential)
- ✅ Maintains local state
- ✅ Can spawn child actors
- ✅ Can send/receive messages to/from other actors
- ✅ Isolates state (no shared mutable state between actors)

### What is the Ask Pattern?
```
Actor 1                    Actor 2
  │                          │
  ├─ ask() returns Future    │
  │                          │
  ├─ Sends message + replyTo──→
  │                          │
  │                    Processes message
  │                          │
  │  ←───────reply message────┤
  │                          │
  ↓                          │
Future completes            │
```

---

## Code Flow with Line References

### 1. Starting the Application

**File: `BankApp.scala` lines 37-79**

```scala
def main(args: Array[String]): Unit = {
  // Step 1: Define root behavior
  val rootBehavior: Behavior[RootCommand] = Behaviors.setup { context =>
    val bankActor = context.spawn(Bank(), "bank")  // Create Bank actor
    Behaviors.receiveMessage { case RetrieveBankActor(replyTo) =>
      replyTo ! bankActor  // Send reference to caller
      Behaviors.same
    }
  }

  // Step 2: Create actor system
  implicit val system: ActorSystem[RootCommand] = 
    ActorSystem(rootBehavior, "BankSystem")

  // Step 3: Get Bank actor reference
  val bankActorFuture: Future[ActorRef[BankCommand]] =
    system.ask(replyTo => RetrieveBankActor(replyTo))

  // Step 4: Start HTTP server with bank actor
  val bindingFuture = Await.result(
    bankActorFuture.flatMap(startHttpServer),
    30.seconds
  )
}
```

**Key Points:**
- `ActorSystem` is the root of all actors
- `Bank()` creates the supervisor actor
- `ask()` pattern waits for response with timeout

---

### 2. HTTP Request Handling

**File: `BankRouter.scala` lines 47-70**

```scala
val routes: Route = pathPrefix("bank-accounts") {
  pathEndOrSingleSlash {
    post {
      entity(as[BankAccountCreationRequest]) { request =>  // Deserialization
        validateRequest(request) {                          // Validation
          onComplete(createBankAccount(request)) {          // Send to actor
            case Success(BankAccountCreatedResponse(id)) =>  // Success case
              respondWithHeader(Location(s"/bank/$id")) {
                complete(StatusCodes.Created)
              }
            case Failure(ex) =>                             // Error case
              complete(StatusCodes.InternalServerError, ...)
          }
        }
      }
    }
  }
}
```

**Flow Breakdown:**
1. `entity(as[...])` - Deserialize JSON body
2. `validateRequest()` - Validate fields
3. `createBankAccount()` - Send ask message
4. `onComplete()` - Handle response when Future completes

---

### 3. Bank Actor Processing

**File: `Bank.scala` lines 33-65**

```scala
def commandHandler(context: ActorContext[BankCommand]) =
  (state, command) =>
    command match {
      case createCommand @ CreateBankAccount(user, currency, balance, replyTo) =>
        // 1. Generate unique ID
        val id = UUID.randomUUID().toString
        
        // 2. Spawn child actor for this account
        val newBankAccount = context.spawn(
          PersistentBankAccount(id), 
          id
        )
        
        // 3. Persist event (goes to Cassandra)
        Effect
          .persist(BankAccountCreatedByBankEvent(id))
          
          // 4. Forward command to new actor
          .thenReply(newBankAccount)(_ => createCommand)
    }
```

**What's happening:**
1. **Generate ID**: Each account gets unique UUID
2. **Spawn Actor**: Create new child actor for account
3. **Persist Event**: Store event in Cassandra (journal)
4. **Forward Command**: Send original command to new actor

---

### 4. Bank Actor State Update

**File: `Bank.scala` lines 68-82**

```scala
def eventHandler(context: ActorContext[BankCommand]) =
  (state, event) =>
    event match {
      case BankAccountCreatedByBankEvent(id) =>
        // Find or create the account actor
        val account = context
          .child(id)  // Look for already-spawned actor
          .getOrElse(
            context.spawn(
              PersistentBankAccount(id),
              id
            )
          )
          .asInstanceOf[ActorRef[BankCommand]]
        
        // Update state: add account to map
        state.copy(accounts = state.accounts + (id -> account))
    }
```

**Why this pattern?**
- During **normal operation**: Actor already spawned in commandHandler
- During **recovery** (restart): No actor yet, so create it here
- This ensures state is always consistent

---

### 5. PersistentBankAccount Processing

**File: `PersistentBankAccount.scala` lines 40-81**

```scala
val commandHandler = (state, command) =>
  command match {
    case CreateBankAccount(user, currency, initialBalance, replyTo) =>
      val id = state.id
      
      // 1. Create account state object
      val bankAccount = BankAccount(id, user, currency, initialBalance)
      
      // 2. Persist event with account details
      Effect
        .persist(BankAccountCreatedEvent(bankAccount))
        
        // 3. Reply with account ID
        .thenReply(replyTo)(_ => BankAccountCreatedResponse(id))
  }
```

**Account State Update:**

```scala
val eventHandler = (state, event) =>
  event match {
    case BankAccountCreatedEvent(bankAccount) =>
      // Replace empty state with actual account
      bankAccount
      
    case BalanceUpdatedEvent(amount) =>
      // Update balance by adding amount
      state.copy(balance = state.balance + amount)
  }
```

---

### 6. Validation

**File: `Validation.scala` lines 49-76**

```scala
// Type-class based validation
def validateMinimum[A: Minimum](
    value: A,
    threshold: Double,
    fieldName: String
): ValidationResult[A] =
  if (minimum(value, threshold)) 
    value.validNel  // Success
  else 
    NegativeValue(fieldName).invalidNel  // Failure

// In request:
val balanceValidation = 
  validateMinimum(request.balance, 0, "balance")
    .combine(validateMinimumAbs(request.balance, 0.01, "balance"))
```

**Validation Result Handling:**

```scala
private def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
  validateEntity(request) match {
    case Valid(_) => 
      routeIfValid  // Proceed with processing
    case Invalid(failures) =>
      complete(StatusCodes.BadRequest, 
        FailureResponse(failures.toList.map(_.errorMessage).mkString(", ")))
  }
```

---

## Key Classes & Their Roles

### 1. BankAccountCreationRequest
**Purpose**: Incoming HTTP request data
**File**: `BankAccountCreationRequest.scala`

```scala
case class BankAccountCreationRequest(
  user: String,
  currency: String,
  balance: Double
) {
  // Convert to command
  def toCommand(replyTo: ActorRef[BankResponse]): BankCommand =
    CreateBankAccount(user, currency, balance, replyTo)
}
```

**Role**:
- Deserialize JSON
- Validate fields
- Convert to command

---

### 2. CreateBankAccount (Command)
**Purpose**: Message sent to actor
**File**: `BankCommand.scala`

```scala
case class CreateBankAccount(
  user: String,
  currency: String,
  initialBalance: Double,
  replyTo: ActorRef[BankResponse]  // Where to send response
) extends BankCommand
```

**Role**:
- Tells actor what to do
- Contains all needed info
- Includes reply address

---

### 3. BankAccountCreatedByBankEvent (Event)
**Purpose**: Persisted record of what happened (Bank level)
**File**: `BankEvent.scala`

```scala
case class BankAccountCreatedByBankEvent(id: String) extends BankEvent
```

**Role**:
- Stored in Cassandra journal
- Used to reconstruct state on restart
- Audit trail of all accounts created

---

### 4. BankAccountCreatedEvent (Event)
**Purpose**: Persisted record of what happened (Account level)
**File**: `PersistentBankAccountEvent.scala`

```scala
case class BankAccountCreatedEvent(bankAccount: BankAccount) 
  extends PersistentBankAccountEvent
```

**Role**:
- Stored in Cassandra per-account
- Contains full account details
- Allows account recreation

---

### 5. BankAccountCreatedResponse (Response)
**Purpose**: Response from actor to HTTP layer
**File**: `BankResponse.scala`

```scala
case class BankAccountCreatedResponse(id: String) extends BankResponse
```

**Role**:
- Sent back via replyTo
- Completes the ask pattern Future
- HTTP layer uses to generate response

---

### 6. BankAccount (State)
**Purpose**: Current state of an account
**File**: `BankAccount.scala`

```scala
case class BankAccount(
  id: String,
  user: String,
  currency: String,
  balance: Double
)
```

**Role**:
- Held in memory in PersistentBankAccount actor
- Updated by eventHandler
- Returned in responses

---

### 7. BankState (State)
**Purpose**: Current state of Bank actor
**File**: `BankState.scala`

```scala
case class BankState(accounts: Map[String, ActorRef[BankCommand]])
```

**Role**:
- Maps account ID to its actor
- Used to route commands to correct actor
- Updated by eventHandler

---

## How to Debug

### 1. Trace a Request

**Steps:**
1. HTTP request comes in → Look at `BankRouter.scala`
2. Find the matching route → Follow the `onComplete` handler
3. See what command is created → Look at `toCommand()` method
4. Follow where command is sent → `bank.ask(...)`
5. Find which actor receives it → Look at corresponding actor's `commandHandler`
6. Find what event is persisted → Look at `Effect.persist(...)`
7. See state update → Look at `eventHandler`
8. See response → Look at `thenReply(...)`

### 2. Check Cassandra Data

```bash
# Connect to Cassandra
docker exec -it cassandra cqlsh 127.0.0.1 9042

# View keyspaces
DESCRIBE KEYSPACES;

# Use journal keyspace
USE mini_bank_journal;

# See all tables
DESCRIBE TABLES;

# View all events
SELECT * FROM messages;

# View specific account's events
SELECT * FROM messages WHERE persistence_id='uuid-xxx' ALLOW FILTERING;

# View account creation count
SELECT COUNT(*) FROM messages WHERE persistence_id='bank';
```

### 3. Add Logging

**In any scala file:**

```scala
context.log.info(s"Processing command: $command")
context.log.warn(s"Account $id not found")
context.log.error(s"Unexpected error: $ex")
```

Logs appear in console output.

### 4. Set Breakpoints

In JetBrains IDE:
1. Click left margin next to line number
2. Red dot appears (breakpoint)
3. Run app in debug mode
4. Execution stops at breakpoint

---

## Common Questions

### Q1: How does ask pattern work?
**A:**
```
HTTP Layer asks Bank actor: "Create account, reply to me"
  ↓
Bank actor processes, replies
  ↓
ask pattern's Future completes
  ↓
HTTP layer gets response, sends HTTP status back
```

### Q2: Why two actors (Bank + PersistentBankAccount)?
**A:**
- **Bank**: Supervisor, manages all accounts, routes commands
- **PersistentBankAccount**: Individual account, handles account operations
- **Benefit**: Separation of concerns, better scalability

### Q3: Why is event sourcing better?
**A:**
```
Traditional: Store only current state
  Problem: Can't see history, hard to debug

Event Sourcing: Store all events
  Benefit: 
  ✓ Complete audit trail
  ✓ Can replay to any point in time
  ✓ Can detect bugs by replaying events
  ✓ Fault tolerant (can restore from events)
```

### Q4: What happens if server crashes?
**A:**
```
Server crash
  ↓
Restart application
  ↓
AKKA persistence loads from Cassandra journal
  ↓
Replays all events for all actors
  ↓
Actors recover their state
  ↓
Ready for new requests (as if nothing happened)
```

### Q5: Where is account data stored?
**A:**
- **In Memory**: Actor's local state (fast access)
- **Cassandra Journal**: Events (durable, for recovery)
- **Cassandra Snapshot**: Periodic state snapshots (faster recovery)

### Q6: Why do we need replyTo?
**A:**
```
// Without replyTo: Fire and forget
actor ! command
// Response? No idea...

// With replyTo: Request-response pattern
actor ! command(replyTo = self)
// Actor replies to 'self', we get response
```

### Q7: What's the difference between these events?

| Event | Stored By | Purpose |
|-------|-----------|---------|
| `BankAccountCreatedByBankEvent` | Bank Actor | Track accounts created (at bank level) |
| `BankAccountCreatedEvent` | PersistentBankAccount | Store account details (at account level) |

### Q8: How does validation work?
**A:**
```
Request comes in
  ↓
validateEntity() called
  ↓
Checks each field with type-class validators
  ↓
Returns Valid(request) or Invalid(errors)
  ↓
If Invalid: Return 400 Bad Request
If Valid: Continue to command creation
```

### Q9: What does Effect do?
**A:**
```
Effect.persist(event)     → Store event in Cassandra
  .thenReply(actor)(...)  → Then send reply to actor
  
OR

Effect.reply(actor)(...)  → Just send reply (no persist)
```

### Q10: Why do we need both commandHandler and eventHandler?
**A:**
```
commandHandler:
  - Runs when command arrives
  - Decides what event to persist
  - Can do complex logic/validation

eventHandler:
  - Runs after event is persisted
  - Updates state based on event
  - Simple state transitions
  - Also runs during recovery (replay)
```

---

## State Flow Visualization

### Creating an Account

```
┌─────────────────────────────────────────────────────────────────┐
│ REQUEST LAYER                                                   │
│ POST /bank-accounts                                             │
│ {"user":"john", "currency":"EUR", "balance": 1000.0}          │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────────────────────────┐
│ HTTP ROUTER (BankRouter.scala)                                  │
│ 1. Deserialize JSON → BankAccountCreationRequest               │
│ 2. Validate fields                                              │
│ 3. Convert to CreateBankAccount command                         │
│ 4. Send via bank.ask()                                          │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────────────────────────┐
│ BANK ACTOR (Bank.scala)                                         │
│ 1. commandHandler: Generate UUID                                │
│ 2. Spawn PersistentBankAccount(uuid)                           │
│ 3. Effect.persist(BankAccountCreatedByBankEvent(uuid))         │
│ 4. Forward to PersistentBankAccount                             │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────────────────────────┐
│ PERSISTENT BANK ACCOUNT ACTOR (PersistentBankAccount.scala)    │
│ 1. commandHandler: Create BankAccount object                   │
│ 2. Effect.persist(BankAccountCreatedEvent(account))            │
│ 3. thenReply with BankAccountCreatedResponse(id)               │
│ 4. eventHandler: Update state with account details             │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────────────────────────┐
│ CASSANDRA PERSISTENCE (Journal)                                 │
│ - mini_bank_journal keyspace                                    │
│ - messages table stores all events                              │
│ - BankAccountCreatedByBankEvent stored (bank actor)             │
│ - BankAccountCreatedEvent stored (account actor)                │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────────────────────────┐
│ RESPONSE LAYER                                                  │
│ HTTP 201 Created                                                │
│ Location: /bank-accounts/{uuid}                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Quick Reference: Message Flow

```
POST Request
    │
    ├─→ BankRouter: Deserialize & Validate
    │       │
    │       └─→ BankAccountCreationRequest (data class)
    │           │
    │           └─→ toCommand(replyTo) 
    │               │
    │               └─→ CreateBankAccount (message)
    │                   │
    │                   └─→ bank.ask() [Future-based ask pattern]
    │                       │
    │                       ├─→ Bank.commandHandler():
    │                       │   ├─ Generate UUID
    │                       │   ├─ Spawn child PersistentBankAccount
    │                       │   ├─ Effect.persist(BankAccountCreatedByBankEvent)
    │                       │   └─ Forward command to child
    │                       │       │
    │                       │       ├─→ PersistentBankAccount.commandHandler():
    │                       │       │   ├─ Create BankAccount object
    │                       │       │   ├─ Effect.persist(BankAccountCreatedEvent)
    │                       │       │   └─ thenReply(BankAccountCreatedResponse)
    │                       │       │       │
    │                       │       │       ├─→ Cassandra: Store events
    │                       │       │       │
    │                       │       │       ├─→ eventHandler: Update PersistentBankAccount state
    │                       │       │       │
    │                       │       │       └─→ Response sent back via replyTo
    │                       │       │
    │                       │       └─→ Bank.eventHandler(): Update Bank state
    │                       │
    │                       └─→ Future[BankResponse] completes
    │
    └─→ HTTP Response: 201 Created
        Location: /bank-accounts/{uuid}
```

---

## Summary Checklist

When understanding a request, ask yourself:

- [ ] What HTTP method and path? (`POST /bank-accounts`)
- [ ] What request data? (`BankAccountCreationRequest`)
- [ ] What validation? (Required fields, balance >= 0.01)
- [ ] What command? (`CreateBankAccount`)
- [ ] Which actor handles it? (`Bank`, then `PersistentBankAccount`)
- [ ] What events are persisted? (2 events: Bank-level + Account-level)
- [ ] What state is updated? (Bank's accounts map + PersistentBankAccount's balance)
- [ ] What's the response? (`BankAccountCreatedResponse(id)`)
- [ ] What HTTP status? (`201 Created`)
- [ ] Where's data stored? (Cassandra journal + in-memory actor state)

---

Good luck learning AKKA! 🎯

