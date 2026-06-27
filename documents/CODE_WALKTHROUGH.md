# Code Walkthrough - Follow a POST Request

This document walks you through the actual code as a POST request flows through the system.

---

## Step-by-Step Code Walkthrough

### 🚀 Step 1: Client Sends HTTP Request

```bash
curl -X POST http://localhost:8080/bank-accounts \
  -H 'Content-Type: application/json' \
  -d '{"user":"john", "currency":"EUR", "balance": 1000.0}'
```

---

### 📥 Step 2: HTTP Server Receives Request

**Location**: `BankApp.scala` lines 18-35

```scala
def startHttpServer(
    bank: ActorRef[BankCommand]
)(implicit system: ActorSystem[_]): Future[akka.http.scaladsl.Http.ServerBinding] = {
  implicit val ec: ExecutionContext = system.executionContext
  val router = new BankRouter(bank)      // ← Create router with bank actor
  val routes = router.routes              // ← Get route definitions
  
  val httpBindingFuture = Http()
    .newServerAt("localhost", 8080)       // ← Listen on port 8080
    .bind(routes)                          // ← Bind routes to port
  
  httpBindingFuture.onComplete {
    case Success(binding) =>
      val address = binding.localAddress
      println(s"Server online at http://${address.getHostString}:${address.getPort}")
    case Failure(ex) =>
      println(s"Failed to bind: $ex")
  }
  
  httpBindingFuture
}
```

**What happens:**
- AKKA HTTP server receives POST request on port 8080
- Request path `/bank-accounts` matches a route
- Request body is JSON: `{"user":"john", "currency":"EUR", "balance": 1000.0}`

---

### 🛣️ Step 3: Route Matching

**Location**: `BankRouter.scala` lines 47-70

```scala
val routes: Route = pathPrefix("bank-accounts") {  // ← Match path prefix
  pathEndOrSingleSlash {                             // ← Match exact path
    post {                                           // ← Match HTTP POST method
      entity(as[BankAccountCreationRequest]) { request =>  // ← STEP 1: Deserialize JSON
        validateRequest(request) {                   // ← STEP 2: Validate
          onComplete(createBankAccount(request)) {   // ← STEP 3: Send command
            case Success(BankAccountCreatedResponse(id)) =>  // ← STEP 4: Handle response
              respondWithHeader(Location(s"/bank/$id")) {
                complete(StatusCodes.Created)        // ← Return 201
              }
            case Failure(ex) =>
              complete(StatusCodes.InternalServerError, ...)
          }
        }
      }
    }
  }
}
```

**Code Path:**
```
POST /bank-accounts
  │
  └─→ pathPrefix("bank-accounts")  ✓ Match
      │
      └─→ pathEndOrSingleSlash      ✓ Match (no ID in path)
          │
          └─→ post                  ✓ Match (POST method)
              │
              └─→ entity(as[...])   ← Jump to Step 4
```

---

### 🔍 Step 4: JSON Deserialization

**Location**: `BankRouter.scala` line 50

```scala
entity(as[BankAccountCreationRequest]) { request =>
  // ↑ Circe deserializes JSON to Scala object
  // at this point, 'request' contains:
  // BankAccountCreationRequest(
  //   user = "john",
  //   currency = "EUR",
  //   balance = 1000.0
  // )
}
```

**Details:**
- Circe (via `de.heikoseeberger.akkahttpcirce`) deserializes JSON
- Type `BankAccountCreationRequest` is inferred from `as[BankAccountCreationRequest]`
- If JSON doesn't match schema → 400 Bad Request

---

### ✅ Step 5: Request Validation

**Location**: `BankRouter.scala` lines 37-45

```scala
private def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
  validateEntity(request) match {
    case Valid(_) => 
      routeIfValid  // ← If all validations pass, execute this route
    case Invalid(failures) =>
      complete(
        StatusCodes.BadRequest,
        FailureResponse(failures.toList.map(_.errorMessage).mkString(", "))
      )
      // ← If validation fails, return 400 Bad Request
  }
```

**What `validateRequest` does:**

1. Get implicit `Validator[BankAccountCreationRequest]`
2. Call `validator.validate(request)`
3. Check result: Valid or Invalid
4. If Invalid → Return error
5. If Valid → Continue to next step

**The Validator**:

**Location**: `BankAccountCreationRequest.scala` lines 10-26

```scala
implicit val validator: Validator[BankAccountCreationRequest] =
  new Validator[BankAccountCreationRequest] {
    override def validate(
        request: BankAccountCreationRequest
    ): ValidationResult[BankAccountCreationRequest] = {
      // Validate each field
      val userValidation = validateRequired(request.user, "user")
      // ↑ Check: user is not empty
      
      val currencyValidation = validateRequired(request.currency, "currency")
      // ↑ Check: currency is not empty
      
      val balanceValidation = 
        validateMinimum(request.balance, 0, "balance")          // balance >= 0
          .combine(validateMinimumAbs(request.balance, 0.01, "balance"))  // abs(balance) >= 0.01
      // ↑ Check: balance >= 0 AND abs(balance) >= 0.01
      
      // Combine all validations
      (
        userValidation,
        currencyValidation,
        balanceValidation
      ).mapN(BankAccountCreationRequest.apply)
      // ↑ If all valid, return request. If any invalid, return errors.
    }
  }
```

**Validation Logic** (from `Validation.scala`):

```scala
implicit val requiredString: Required[String] = _.nonEmpty
implicit val minimumDouble: Minimum[Double] = _ >= _
implicit val minimumDoubleAbs: MinimumAbs[Double] = Math.abs(_) >= _

def validateRequired[A: Required](value: A, fieldName: String): ValidationResult[A] =
  if (required(value)) 
    value.validNel         // ← Success
  else 
    EmptyField(fieldName).invalidNel  // ← Failure

def validateMinimum[A: Minimum](value: A, threshold: Double, fieldName: String) =
  if (minimum(value, threshold)) 
    value.validNel
  else if (threshold == 0) 
    NegativeValue(fieldName).invalidNel
  else 
    BelowMinimumValue(fieldName, threshold).invalidNel
```

**For our request:**
```
user = "john"
  └─→ validateRequired("john", "user")
      └─→ "john".nonEmpty ✓ True
          └─→ Valid

currency = "EUR"
  └─→ validateRequired("EUR", "currency")
      └─→ "EUR".nonEmpty ✓ True
          └─→ Valid

balance = 1000.0
  └─→ validateMinimum(1000.0, 0, "balance")
      └─→ 1000.0 >= 0 ✓ True
          └─→ Valid
  └─→ validateMinimumAbs(1000.0, 0.01, "balance")
      └─→ abs(1000.0) >= 0.01 ✓ True
          └─→ Valid

Result: Valid(BankAccountCreationRequest(...))
```

---

### 🔄 Step 6: Convert Request to Command

**Location**: `BankAccountCreationRequest.scala` lines 28-31

```scala
case class BankAccountCreationRequest(user: String, currency: String, balance: Double) {
  def toCommand(replyTo: ActorRef[BankResponse]): BankCommand =
    CreateBankAccount(user, currency, balance, replyTo)
}
```

**In context** (from BankRouter):

```scala
private def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
  bank.ask(replyTo => request.toCommand(replyTo))
  //                          ↑
  //        Calls: request.toCommand(replyTo)
  //        Returns: CreateBankAccount(
  //                   user = "john",
  //                   currency = "EUR",
  //                   initialBalance = 1000.0,
  //                   replyTo = ActorRef[BankResponse]
  //                 )
```

**The Command**:

**Location**: `BankCommand.scala` lines 8-13

```scala
case class CreateBankAccount(
    user: String,
    currency: String,
    initialBalance: Double,
    replyTo: ActorRef[BankResponse]  // ← Where to send response back
) extends BankCommand
```

---

### 📤 Step 7: Send Command to Bank Actor (Ask Pattern)

**Location**: `BankRouter.scala` lines 25-26

```scala
private def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
  bank.ask(replyTo => request.toCommand(replyTo))
  //   ↑
  // ask() is imported from: akka.actor.typed.scaladsl.AskPattern._
  // ask() signature:
  //   def ask[A](actor: ActorRef[A])(f: ActorRef[Reply] => A)(implicit timeout: Timeout): Future[Reply]
  //
  // Step by step:
  // 1. Creates a temporary ActorRef (replyTo) that will receive the response
  // 2. Calls f(replyTo) which is: request.toCommand(replyTo)
  //    This creates: CreateBankAccount(..., replyTo = temporary actor)
  // 3. Sends CreateBankAccount to bank actor
  // 4. Returns Future[BankResponse] that completes when response arrives
  // 5. If no response after 15 seconds (timeout), Future fails with TimeoutException
```

**Timeout Setting** (from `BankRouter.scala` line 23):

```scala
implicit val timeout: Timeout = Timeout(15.seconds)
```

**Behind the scenes:**
```
HTTP Thread                     Bank Actor Thread
    │                                │
    ├─ Create temp ActorRef          │
    │  for reply                      │
    │                                 │
    ├─ Send CreateBankAccount ──────→ ├─ Receive command
    │  (with replyTo address)         │
    │                                 ├─ Process command
    │  Return Future                  │
    │  (completes when reply         ├─ Send response to replyTo
    │   received or timeout)          │
    │                                 │
    ← Receive response ◄──────────────┤
    │
    ├─ Future completes
    │  (Success or Failure)
    │
    └─ Continue with onComplete handler
```

---

### 🏦 Step 8: Bank Actor Receives Command

**Location**: `Bank.scala` lines 85-92

```scala
def apply(): Behavior[BankCommand] = Behaviors.setup { context =>
  EventSourcedBehavior[BankCommand, BankEvent, BankState](
    persistenceId = PersistenceId.ofUniqueId("bank"),
    emptyState = BankState(Map()),  // ← Initial state: empty map
    commandHandler = commandHandler(context),  // ← Processes commands
    eventHandler = eventHandler(context)      // ← Processes events
  ).onPersistFailure(SupervisorStrategy.restartWithBackoff(200.millis, 5.seconds, 0.1))
}
```

**Command Handler**:

**Location**: `Bank.scala` lines 33-65

```scala
def commandHandler(
    context: ActorContext[BankCommand]
): (BankState, BankCommand) => Effect[BankEvent, BankState] =
  (state, command) =>
    command match {
      case createCommand @ CreateBankAccount(_, _, _, _) =>  // ← Match on command type
        // Step 1: Generate unique ID
        val id = UUID.randomUUID().toString
        println(s"Creating account with ID: $id")
        
        // Step 2: Spawn child PersistentBankAccount actor
        val newBankAccount = context.spawn(
          PersistentBankAccount(id),  // ← Pass ID to actor
          id                           // ← Name for actor
        )
        
        // Step 3: Prepare effect (what to do)
        Effect
          .persist(BankAccountCreatedByBankEvent(id))  // ← Step 1: Persist event
          .thenReply(newBankAccount)(_ => createCommand)  // ← Step 2: Forward command to child
        // ↑
        // This returns:
        // Effect that will:
        // 1. Persist BankAccountCreatedByBankEvent(id) to Cassandra
        // 2. When persisted, forward the original CreateBankAccount command to newBankAccount
    }
```

**What this Effect does:**

```
Effect.persist(event)              ← Store event durably
  ↓
Wait for Cassandra acknowledgement
  ↓
.thenReply(actor)(message)        ← Then send message to actor
  ↓
Create & forward CreateBankAccount to newBankAccount
  ↓
Return Control to actor system
```

---

### 💾 Step 9: Persist Event to Cassandra

**Location**: (AKKA Persistence - automatic)

The `Effect.persist()` call triggers:

```scala
Effect.persist(BankAccountCreatedByBankEvent(id))
// Event to persist: BankAccountCreatedByBankEvent("uuid-abc-123")

// AKKA Persistence does:
// 1. Serialize event to bytes
// 2. Connect to Cassandra
// 3. INSERT into messages table:
//    persistence_id = "bank"
//    sequence_nr = 1 (or 2, 3, ... if more events)
//    event = serialized BankAccountCreatedByBankEvent
// 4. Wait for Cassandra ACK
// 5. Call eventHandler with the event
```

**Cassandra Query (approximate):**

```sql
-- AKKA Cassandra plugin executes something like:
INSERT INTO mini_bank_journal.messages (
  persistence_id,
  sequence_nr,
  event
) VALUES (
  'bank',
  1,
  <serialized_BankAccountCreatedByBankEvent>
);
```

---

### 🔄 Step 10: Bank Actor Updates State

**Location**: `Bank.scala` lines 68-82

```scala
def eventHandler(context: ActorContext[BankCommand]): (BankState, BankEvent) => BankState =
  (state, event) =>
    event match {
      case BankAccountCreatedByBankEvent(id) =>
        // Current state: BankState(accounts = Map())
        // Event: BankAccountCreatedByBankEvent("uuid-abc-123")
        
        // Find or create the account actor
        val account = context
          .child(id)  // ← Look for already-spawned actor
          .getOrElse(
            context.spawn(
              PersistentBankAccount(id),
              id
            )
          )
          .asInstanceOf[ActorRef[BankCommand]]
        
        // Update state by adding account to map
        state.copy(accounts = state.accounts + (id -> account))
        // ↑ Returns new state:
        // BankState(accounts = Map("uuid-abc-123" -> ActorRef[...]))
    }
```

**State Transition:**

```
Before Event:
  BankState(accounts = Map())

Event arrives:
  BankAccountCreatedByBankEvent("uuid-abc-123")

After eventHandler:
  BankState(accounts = Map(
    "uuid-abc-123" -> ActorRef[PersistentBankAccount]
  ))
```

---

### ⚡ Step 11: Forward Command to Child Actor

After event is persisted and state updated, `.thenReply()` forwards:

```scala
.thenReply(newBankAccount)(_ => createCommand)
```

The `CreateBankAccount` command is sent to the newly spawned `PersistentBankAccount` actor:

```
Bank Actor sends:
  CreateBankAccount(
    user = "john",
    currency = "EUR",
    initialBalance = 1000.0,
    replyTo = <ActorRef that will forward to HTTP layer>
  )
```

---

### 👤 Step 12: PersistentBankAccount Processes Command

**Location**: `PersistentBankAccount.scala` lines 91-98

```scala
def apply(id: String): Behavior[BankCommand] =
  EventSourcedBehavior[BankCommand, PersistentBankAccountEvent, BankAccount](
    persistenceId = PersistenceId.ofUniqueId(id),  // ← Use account ID
    emptyState = BankAccount(id, "", "", 0.0),    // ← Initial empty state
    commandHandler = commandHandler,               // ← Command processing
    eventHandler = eventHandler                    // ← Event processing
  ).onPersistFailure(SupervisorStrategy.restartWithBackoff(200.millis, 5.seconds, 0.1))
```

**Command Handler**:

**Location**: `PersistentBankAccount.scala` lines 40-81

```scala
val commandHandler = (state, command) =>
  command match {
    case CreateBankAccount(user, currency, initialBalance, replyTo) =>
      // ↑ Match on CreateBankAccount
      
      // Current state: BankAccount(id="uuid-abc-123", user="", currency="", balance=0.0)
      // Command has: user="john", currency="EUR", initialBalance=1000.0
      
      val id = state.id  // Get ID from current state ("uuid-abc-123")
      
      // Create event with full account details
      val bankAccount = BankAccount(
        id,
        user,
        currency,
        initialBalance
      )
      // ↑ BankAccount("uuid-abc-123", "john", "EUR", 1000.0)
      
      // Create effect: persist event, then reply
      Effect
        .persist(BankAccountCreatedEvent(bankAccount))  // ← Persist full account
        .thenReply(replyTo)(_ => BankAccountCreatedResponse(id))
        // ↑ After persisting, send BankAccountCreatedResponse("uuid-abc-123") back to HTTP layer
  }
```

---

### 💾 Step 13: PersistentBankAccount Persists Event

```scala
Effect.persist(BankAccountCreatedEvent(bankAccount))

// AKKA Persistence does:
// 1. Serialize BankAccountCreatedEvent(BankAccount(...))
// 2. INSERT into messages table:
//    persistence_id = "uuid-abc-123"
//    sequence_nr = 1
//    event = serialized BankAccountCreatedEvent
// 3. Wait for Cassandra ACK
// 4. Call eventHandler
```

**Cassandra now has:**

```
Table: mini_bank_journal.messages

| persistence_id  | sequence_nr | event                                    |
|-----------------|-------------|------------------------------------------|
| bank            | 1           | BankAccountCreatedByBankEvent("uuid...")   |
| uuid-abc-123    | 1           | BankAccountCreatedEvent(BankAccount(...)) |
```

---

### 📋 Step 14: PersistentBankAccount Updates State

**Location**: `PersistentBankAccount.scala` lines 83-89

```scala
val eventHandler: (BankAccount, PersistentBankAccountEvent) => BankAccount = 
  (state, event) =>
    event match {
      case BankAccountCreatedEvent(bankAccount) =>
        // ↑ Match on the event
        
        // Current state: BankAccount("uuid-abc-123", "", "", 0.0)
        // Event contains: BankAccount("uuid-abc-123", "john", "EUR", 1000.0)
        
        // Simply replace state with account from event
        bankAccount
        // ↑ Returns: BankAccount("uuid-abc-123", "john", "EUR", 1000.0)
    }
```

**State Transition:**

```
Before Event:
  BankAccount(id="uuid-abc-123", user="", currency="", balance=0.0)

Event:
  BankAccountCreatedEvent(BankAccount(
    id="uuid-abc-123",
    user="john",
    currency="EUR",
    balance=1000.0
  ))

After eventHandler:
  BankAccount(id="uuid-abc-123", user="john", currency="EUR", balance=1000.0)
```

---

### 📨 Step 15: Send Response Back

```scala
.thenReply(replyTo)(_ => BankAccountCreatedResponse(id))

// This sends:
BankAccountCreatedResponse("uuid-abc-123")
// to the replyTo ActorRef that was passed in the command
// (which was created by the ask pattern in BankRouter)
```

---

### 🎁 Step 16: Future Completes

Back in `BankRouter.scala`:

```scala
private def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
  bank.ask(replyTo => request.toCommand(replyTo))
  // ↑ This Future now receives:
  // BankAccountCreatedResponse("uuid-abc-123")
  // and completes successfully!
```

---

### 🔄 Step 17: Handle Response in onComplete

**Location**: `BankRouter.scala` lines 52-67

```scala
onComplete(createBankAccount(request)) {
  case Success(BankAccountCreatedResponse(id)) =>
    // ↑ Match on successful response
    // id = "uuid-abc-123"
    
    respondWithHeader(Location(s"/bank/$id")) {
      complete(StatusCodes.Created)
    }
    // ↑ Return HTTP 201 Created with Location header
    
  case Success(_) =>
    // Some other response type (unexpected)
    complete(
      StatusCodes.InternalServerError,
      FailureResponse("Unexpected response from bank actor")
    )
    
  case Failure(ex) =>
    // ask pattern failed (timeout, etc)
    complete(
      StatusCodes.InternalServerError,
      FailureResponse(s"Failed to create account: ${ex.getMessage}")
    )
}
```

---

### 📤 Step 18: HTTP Response Sent to Client

```
HTTP/1.1 201 Created
Location: /bank-accounts/uuid-abc-123
Content-Length: 0

[Empty body]
```

---

## Complete Execution Timeline

```
Time  Component              Action
────  ──────────────────────────────────────────────────────────────
T0    Client                 Send POST /bank-accounts
      │
T1    HTTP Server            Receive request
      │ Deserialize JSON
      │ Match route
      │
T2    BankRouter             entity(as[BankAccountCreationRequest])
      │ Deserialize complete
      │
T3    BankRouter             validateEntity(request)
      │ All validations pass
      │
T4    BankRouter             request.toCommand(replyTo)
      │ Create CreateBankAccount command
      │
T5    BankRouter             bank.ask(...)
      │ Send command to Bank actor
      │ Return Future
      │ Start waiting for response...
      │
T6    Bank Actor             Receive CreateBankAccount
      │ commandHandler triggered
      │
T7    Bank Actor             UUID.randomUUID()
      │ Generate: "uuid-abc-123"
      │
T8    Bank Actor             context.spawn(PersistentBankAccount(id), id)
      │ Spawn child actor
      │
T9    Bank Actor             Effect.persist(BankAccountCreatedByBankEvent(id))
      │ Serialize event
      │ Send to Cassandra
      │
T10   Cassandra             INSERT into messages
      │ Store event
      │ Return ACK
      │
T11   Bank Actor             eventHandler(state, event)
      │ Update state
      │ state.accounts += ("uuid-abc-123" -> actor)
      │
T12   Bank Actor             .thenReply(newBankAccount)(_ => createCommand)
      │ Send CreateBankAccount to PersistentBankAccount
      │
T13   PersistentBankAccount  Receive CreateBankAccount
      │ commandHandler triggered
      │
T14   PersistentBankAccount  Create BankAccount object
      │ BankAccount("uuid-abc-123", "john", "EUR", 1000.0)
      │
T15   PersistentBankAccount  Effect.persist(BankAccountCreatedEvent(account))
      │ Serialize event
      │ Send to Cassandra
      │
T16   Cassandra             INSERT into messages
      │ Store event
      │ Return ACK
      │
T17   PersistentBankAccount  eventHandler(state, event)
      │ Update state
      │ state = BankAccount("uuid-abc-123", "john", "EUR", 1000.0)
      │
T18   PersistentBankAccount  .thenReply(replyTo)(_ => BankAccountCreatedResponse(id))
      │ Send response back
      │
T19   HTTP Layer             Future receives response
      │ onComplete handler triggered
      │
T20   HTTP Layer             Match Success(BankAccountCreatedResponse(id))
      │ id = "uuid-abc-123"
      │
T21   HTTP Layer             respondWithHeader(Location(s"/bank/$id"))
      │ Add Location header
      │ Return 201 Created
      │
T22   Client                 Receive HTTP 201 Created
                             Location: /bank-accounts/uuid-abc-123
```

---

## Summary

The complete flow involves:

1. **HTTP Layer**: Deserialization, validation, routing
2. **Command Creation**: Request → Command
3. **Ask Pattern**: Synchronous-style communication via Futures
4. **Bank Actor**: Spawns child, persists supervisor event, updates state
5. **Persistence**: Events stored in Cassandra (durably)
6. **Child Actor**: Processes command, persists account event, updates state
7. **Response**: Bubbles back through reply addresses
8. **HTTP Response**: 201 Created with Location header

All of this happens in milliseconds, with complete fault tolerance via event sourcing! 🚀

