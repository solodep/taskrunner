package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/solodep/taskrunner/internal/model"
)

// Сохраняем event_id и решение отказа между повторами при обрыве COMMIT.
type finishReceipt struct {
	eventID  int64
	decision error
	detail   string
}

func (r *finishReceipt) record(ctx context.Context, tx pgx.Tx, task Task, event string) error {
	return tx.QueryRow(ctx, `INSERT INTO task_events(task_id, event_type, attempt, worker_id, detail)
		VALUES ($1, $2, $3, $4, $5) RETURNING event_id`, task.ID, event, task.Attempt, task.Worker, r.detail).Scan(&r.eventID)
}

// Finish дает одну дополнительную попытку транзакции при временном сбое или обрыве COMMIT.
func Finish(ctx context.Context, db TransactionStarter, task Task, result model.Result, computeErr error) error {
	var receipt finishReceipt
	for i := 0; ; i++ {
		callCtx, cancel := context.WithTimeout(ctx, transactionTimeout)
		uncertain, err := finishWithLockWait(callCtx, db, task, result, computeErr, &receipt)
		cancel()
		if err == nil || i == 1 || ctx.Err() != nil || (!uncertain && !TemporaryDBError(err)) {
			return err
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			if sleepErr := sleepWithJitter(ctx, 25*time.Millisecond); sleepErr != nil {
				return sleepErr
			}
		}
	}
}

// При коротком lock_timeout на стороне Postgres повторяем попытку записи после небольшой паузы.
func finishWithLockWait(ctx context.Context, db TransactionStarter, task Task, result model.Result, computeErr error, receipt *finishReceipt) (bool, error) {
	for delay := 25 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		uncertain, err := finishOnce(ctx, db, task, result, computeErr, receipt)
		if uncertain || !isLockTimeout(err) {
			return uncertain, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func finishOnce(ctx context.Context, db TransactionStarter, task Task, result model.Result, computeErr error, receipt *finishReceipt) (bool, error) {
	tx, err := beginQueueTx(ctx, db)
	if err != nil {
		return false, err
	}
	defer rollbackTx(tx)
	decision := applyFinish(ctx, tx, task, result, computeErr, receipt)
	rejected := errors.Is(decision, ErrOwnershipLost) || errors.Is(decision, ErrResultConflict)
	if decision != nil && !rejected {
		return false, decision
	}
	if err := tx.Commit(ctx); err != nil {
		return commitOutcomeUnknown(err), err
	}
	return false, decision
}

func applyFinish(ctx context.Context, tx pgx.Tx, task Task, result model.Result, computeErr error, receipt *finishReceipt) error {
	var rejection error
	reason, err := ownership(ctx, tx, task)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOwnershipLost
	}
	if err != nil {
		return err
	}
	// Сверяем именно свое событие из предыдущей транзакции после блокировки строки задачи.
	if receipt.eventID != 0 {
		recorded, err := eventRecorded(ctx, tx, task.ID, receipt.eventID)
		if err != nil {
			return err
		}
		if recorded {
			return receipt.decision
		}
	}
	// Если предыдущая попытка уже вынесла отказ, но не успела закоммитить событие, повторяем запись.
	if receipt.decision != nil {
		if err := receipt.record(ctx, tx, task, "finish_rejected"); err != nil {
			return err
		}
		return receipt.decision
	}
	if reason == "task is completed" && computeErr == nil {
		// В tasks.worker_id после завершения лежит NULL, поэтому владельца читаем из task_events.
		var accepted model.Result
		var owner string
		err = tx.QueryRow(ctx, `SELECT r.order_count, r.total_kopecks, e.worker_id
				FROM results r JOIN task_events e ON e.task_id = r.task_id
					AND e.attempt = r.accepted_attempt AND e.event_type = 'completed'
				WHERE r.task_id = $1 AND r.accepted_attempt = $2`, task.ID, task.Attempt).
			Scan(&accepted.Count, &accepted.TotalKopecks, &owner)
		if errors.Is(err, pgx.ErrNoRows) {
			reason = "stale attempt"
		} else if err != nil {
			return err
		} else {
			switch {
			case owner != task.Worker:
				reason = "different owner"
			case accepted != result:
				reason = "different result"
				rejection = ErrResultConflict
			default:
				return nil
			}
		}
	}
	if reason != "" {
		if rejection == nil {
			rejection = ErrOwnershipLost
		}
		receipt.decision, receipt.detail = rejection, reason
		if err := receipt.record(ctx, tx, task, "finish_rejected"); err != nil {
			return err
		}
		return rejection
	}
	status := "completed"
	if computeErr != nil {
		status = "failed"
	} else {
		// INSERT нужен ROW EXCLUSIVE. Не ждем его, пока держим строку tasks:
		// при 55P03 транзакция откатится, и между повторами Renew сможет продлить срок.
		if _, err := tx.Exec(ctx, "LOCK TABLE results IN ROW EXCLUSIVE MODE NOWAIT"); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO results(task_id, accepted_attempt, order_count, total_kopecks)
                VALUES ($1, $2, $3, $4)`, task.ID, task.Attempt, result.Count, result.TotalKopecks)
		if err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, "UPDATE tasks SET status = $2, worker_id = NULL, lease_until = NULL WHERE id = $1", task.ID, status)
	if err != nil {
		return err
	}
	if computeErr != nil {
		receipt.detail = strings.ToValidUTF8(strings.ReplaceAll(computeErr.Error(), "\x00", "\uFFFD"), "\uFFFD")
		return receipt.record(ctx, tx, task, "failed")
	}
	return record(ctx, tx, task, status, "")
}
