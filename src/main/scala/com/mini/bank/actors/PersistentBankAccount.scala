package com.mini.bank.actors

import akka.actor.typed.{ActorRef, Behavior, SupervisorStrategy}
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import com.mini.bank.utility.commands.{
  BankCommand,
  CreateBankAccount,
  GetBankAccount,
  UpdateBalance
}
import com.mini.bank.utility.events.{
  BalanceUpdatedEvent,
  BankAccountCreatedEvent,
  PersistentBankAccountEvent
}
import com.mini.bank.utility.responses.{
  BankAccountBalanceUpdatedResponse,
  BankAccountCreatedResponse,
  BankResponse,
  GetBankAccountResponse
}
import com.mini.bank.utility.states.BankAccount

import scala.util.{Failure, Success, Try}
import scala.concurrent.duration._

// a single bank account
object PersistentBankAccount {

  /*
     - fault tolerance
     - auditing
   */

  // command handler = message handler => persist an event
  // event handler => update state
  // state

  val commandHandler
      : (BankAccount, BankCommand) => Effect[PersistentBankAccountEvent, BankAccount] =
    (state, command) =>
      command match {
        case CreateBankAccount(user, currency, initialBalance, bank) =>
          val id = state.id
          /*
          - bank creates me
          - bank sends me CreateBankAccount
          - I persist BankAccountCreated
          - I update my state
          - reply back to bank with the BankAccountCreatedResponse
          - (the bank surfaces the response to the HTTP server)
           */
          Effect
            .persist(
              BankAccountCreatedEvent(
                BankAccount(
                  id,
                  user,
                  currency,
                  initialBalance
                )
              )
            ) // persisted into Cassandra
            .thenReply(bank)(_ => BankAccountCreatedResponse(id))
        case UpdateBalance(_, _, amount, bank) =>
          val newBalance = state.balance + amount
          // check here for withdrawal
          if (newBalance < 0) // illegal
            Effect.reply(bank)(
              BankAccountBalanceUpdatedResponse(
                Failure(new RuntimeException("Cannot withdraw more than available"))
              )
            )
          else
            Effect
              .persist(BalanceUpdatedEvent(amount))
              .thenReply(bank)(newState => BankAccountBalanceUpdatedResponse(Success(newState)))
        case GetBankAccount(_, bank) =>
          Effect.reply(bank)(GetBankAccountResponse(Some(state)))
      }

  val eventHandler: (BankAccount, PersistentBankAccountEvent) => BankAccount = (state, event) =>
    event match {
      case BankAccountCreatedEvent(bankAccount) =>
        bankAccount
      case BalanceUpdatedEvent(amount) =>
        state.copy(balance = state.balance + amount)
    }

  def apply(id: String): Behavior[BankCommand] =
    EventSourcedBehavior[BankCommand, PersistentBankAccountEvent, BankAccount](
      persistenceId = PersistenceId.ofUniqueId(id),
      emptyState = BankAccount(id, "", "", 0.0),
      commandHandler = commandHandler,
      eventHandler = eventHandler
    ).onPersistFailure(SupervisorStrategy.restartWithBackoff(200.millis, 5.seconds, 0.1))
}
