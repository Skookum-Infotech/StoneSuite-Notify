package notifications

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"stonesuite-notify/deliveries"
)

// ErrNotFound is returned when a notification lookup matches no row for the
// given (tenant, recipient) — including when it exists but belongs to
// someone else, so callers can't distinguish "missing" from "not yours".
var ErrNotFound = errors.New("notification not found")

// Store is the persistence boundary for notifications. Handlers depend on
// this interface (not *PGStore) so they can be tested with a fake store.
type Store interface {
	// CreateIdempotent saves a notification with its attachment and queued
	// deliveries, all or nothing. When in.IdempotencyKey is set and a row with
	// the same (tenant, key) exists, it returns that row with created=false and
	// writes nothing.
	CreateIdempotent(ctx context.Context, in CreateInput) (n *Notification, created bool, err error)
	// Get loads a single notification by id, scoped to tenant only (not
	// recipient) — used by the delivery workers to read title/body/link/
	// recipient_email fresh at send time via notification_id.
	Get(ctx context.Context, tenantID, id string) (*Notification, error)
	// ListForUser returns one page of the recipient's feed, newest first.
	// The bell dropdown passes offset 0; the "view all" screen pages
	// through with a non-zero offset. allowedResources restricts rows to
	// those whose `resource` is in the list; an empty list means
	// unrestricted (see UserContext.AccessibleResources).
	ListForUser(ctx context.Context, tenantID, recipientUserID string, allowedResources []string, unreadOnly bool, limit, offset int) ([]Notification, error)
	// CountForUser returns how many rows ListForUser would return in total
	// under the same filter, ignoring paging — the denominator the "view
	// all" screen needs to render page controls.
	CountForUser(ctx context.Context, tenantID, recipientUserID string, allowedResources []string, unreadOnly bool) (int, error)
	UnreadCount(ctx context.Context, tenantID, recipientUserID string, allowedResources []string) (int, error)
	MarkRead(ctx context.Context, tenantID, recipientUserID, id string) error
	// MarkAllRead marks every unread row within allowedResources as read,
	// so resource-restricted rows are never marked read without the
	// recipient having actually been able to see them.
	MarkAllRead(ctx context.Context, tenantID, recipientUserID string, allowedResources []string) error
	// GetAttachment loads a notification's attachment, if any. Returns
	// (nil, nil) — not an error — when the notification has none, since
	// the overwhelming majority of notifications never do.
	GetAttachment(ctx context.Context, tenantID, notificationID string) (*AttachmentInput, error)
}

// PGStore implements Store against Postgres.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore builds a PGStore backed by the given pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

const notificationColumns = `id, tenant_id, recipient_user_id, recipient_email, actor_user_id, event_type, resource, resource_id, title, body, link, visible_in_app, read_at, created_at`

func scanNotification(row pgx.Row) (*Notification, error) {
	var n Notification
	var recipientUserID *string
	var actorUserID *string
	if err := row.Scan(
		&n.ID, &n.TenantID, &recipientUserID, &n.RecipientEmail, &actorUserID,
		&n.EventType, &n.Resource, &n.ResourceID, &n.Title, &n.Body, &n.Link, &n.VisibleInApp,
		&n.ReadAt, &n.CreatedAt,
	); err != nil {
		return nil, err
	}
	if recipientUserID != nil {
		n.RecipientUserID = *recipientUserID
	}
	if actorUserID != nil {
		n.ActorUserID = *actorUserID
	}
	return &n, nil
}

// Create is CreateIdempotent for callers that don't need to know whether the
// row is new.
func (s *PGStore) Create(ctx context.Context, in CreateInput) (*Notification, error) {
	n, _, err := s.CreateIdempotent(ctx, in)
	return n, err
}

// CreateIdempotent implements Store. The notification row is always written
// regardless of in.VisibleInApp — that flag only gates feed/bell visibility,
// never row existence, since email/push delivery reads this row's content via
// Get regardless of the in-app toggle.
//
// Everything is one transaction because a replay returns success without
// writing anything: a notification committed without its queued email would
// make every retry report success while the email is never sent.
func (s *PGStore) CreateIdempotent(ctx context.Context, in CreateInput) (*Notification, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin create notification: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	n, err := insertNotification(ctx, tx, in)
	if errors.Is(err, pgx.ErrNoRows) {
		existing, err := scanNotification(tx.QueryRow(ctx,
			`SELECT `+notificationColumns+` FROM notifications WHERE tenant_id = $1 AND idempotency_key = $2`,
			in.TenantID, in.IdempotencyKey))
		if err != nil {
			return nil, false, fmt.Errorf("load idempotent notification: %w", err)
		}
		return existing, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("create notification: %w", err)
	}

	if in.Attachment != nil {
		if err := saveAttachmentTx(ctx, tx, n.ID, *in.Attachment); err != nil {
			return nil, false, err
		}
	}
	for _, q := range in.Deliveries {
		if err := deliveries.EnqueueTx(ctx, tx, n.ID, n.TenantID, n.RecipientUserID, q); err != nil {
			return nil, false, fmt.Errorf("queue %s for notification: %w", q.Channel, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit notification: %w", err)
	}
	return n, true, nil
}

// insertNotification inserts one row, or returns pgx.ErrNoRows when
// in.IdempotencyKey is already taken. A concurrent insert of the same key waits
// here until the first one commits or rolls back, so one key yields one row.
func insertNotification(ctx context.Context, tx pgx.Tx, in CreateInput) (*Notification, error) {
	return scanNotification(tx.QueryRow(ctx, `
		INSERT INTO notifications
			(tenant_id, recipient_user_id, recipient_email, actor_user_id, event_type, resource, resource_id, title, body, link, visible_in_app, status_link, status_resource, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+notificationColumns,
		in.TenantID, nullIfEmpty(in.RecipientUserID), in.RecipientEmail, nullIfEmpty(in.ActorUserID), in.EventType,
		in.Resource, in.ResourceID, in.Title, in.Body, in.Link, in.VisibleInApp, in.StatusLink, in.StatusResource,
		nullIfEmpty(in.IdempotencyKey)))
}

// nullIfEmpty stores an unset optional value as SQL NULL.
func nullIfEmpty(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

// Get loads a single notification by id, scoped to tenant only — see the
// Store interface doc for why this is not additionally scoped to recipient.
func (s *PGStore) Get(ctx context.Context, tenantID, id string) (*Notification, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+notificationColumns+`
		FROM notifications WHERE id = $1 AND tenant_id = $2`,
		id, tenantID)

	n, err := scanNotification(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get notification %s: %w", id, err)
	}
	return n, nil
}

// nonNilResources returns allowedResources unchanged, except a nil slice
// becomes a non-nil empty one. pgx binds a nil Go slice as SQL NULL for a
// text[] parameter, and cardinality(NULL::text[]) is NULL, not 0 — so the
// query's "cardinality($n::text[]) = 0" unrestricted-fallback silently
// evaluates to NULL (falsy in a WHERE clause) instead of true, turning
// "no restriction" into "match nothing". A real empty array avoids that:
// cardinality('{}'::text[]) = 0. allowedResources is nil for every caller
// until StoneSuite-Backend mints a non-empty accessible_resources claim, so
// this affected every account, not just resource-restricted ones.
func nonNilResources(allowedResources []string) []string {
	if allowedResources == nil {
		return []string{}
	}
	return allowedResources
}

// ListForUser returns one page of the recipient's notifications, newest
// first.
func (s *PGStore) ListForUser(ctx context.Context, tenantID, recipientUserID string, allowedResources []string, unreadOnly bool, limit, offset int) ([]Notification, error) {
	allowedResources = nonNilResources(allowedResources)
	limit, offset = NormalizePaging(limit, offset)

	query := `SELECT ` + notificationColumns + `
		FROM notifications
		WHERE tenant_id = $1 AND recipient_user_id = $2 AND visible_in_app = true
		AND (cardinality($3::text[]) = 0 OR resource = ANY($3::text[]))`
	if unreadOnly {
		query += ` AND read_at IS NULL`
	}
	// id breaks ties so paging is stable when several rows share a
	// created_at — without it a row can repeat on one page and be skipped
	// on the next.
	query += ` ORDER BY created_at DESC, id DESC LIMIT $4 OFFSET $5`

	rows, err := s.pool.Query(ctx, query, tenantID, recipientUserID, allowedResources, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list notifications: %w", err)
	}
	defer rows.Close()

	notifications := []Notification{}
	for rows.Next() {
		n, err := scanNotification(rows)
		if err != nil {
			return nil, fmt.Errorf("scan notification row: %w", err)
		}
		notifications = append(notifications, *n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate notifications: %w", err)
	}
	return notifications, nil
}

// CountForUser returns the total number of feed rows matching the same
// filter ListForUser applies, ignoring paging.
func (s *PGStore) CountForUser(ctx context.Context, tenantID, recipientUserID string, allowedResources []string, unreadOnly bool) (int, error) {
	allowedResources = nonNilResources(allowedResources)
	query := `SELECT COUNT(*) FROM notifications
		WHERE tenant_id = $1 AND recipient_user_id = $2 AND visible_in_app = true
		AND (cardinality($3::text[]) = 0 OR resource = ANY($3::text[]))`
	if unreadOnly {
		query += ` AND read_at IS NULL`
	}

	var count int
	if err := s.pool.QueryRow(ctx, query, tenantID, recipientUserID, allowedResources).Scan(&count); err != nil {
		return 0, fmt.Errorf("count notifications: %w", err)
	}
	return count, nil
}

// UnreadCount returns the number of unread notifications for the recipient —
// the value the frontend bell polls.
func (s *PGStore) UnreadCount(ctx context.Context, tenantID, recipientUserID string, allowedResources []string) (int, error) {
	allowedResources = nonNilResources(allowedResources)
	var count int
	err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM notifications
		WHERE tenant_id = $1 AND recipient_user_id = $2 AND visible_in_app = true AND read_at IS NULL
		AND (cardinality($3::text[]) = 0 OR resource = ANY($3::text[]))`,
		tenantID, recipientUserID, allowedResources).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count unread notifications: %w", err)
	}
	return count, nil
}

// MarkRead marks a single notification read, scoped to the caller so no one
// can mark (or even probe the existence of) another user's notification.
func (s *PGStore) MarkRead(ctx context.Context, tenantID, recipientUserID, id string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE notifications SET read_at = NOW()
		WHERE id = $1 AND tenant_id = $2 AND recipient_user_id = $3 AND read_at IS NULL`,
		id, tenantID, recipientUserID)
	if err != nil {
		return fmt.Errorf("mark notification %s read: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// MarkAllRead marks every unread notification within allowedResources for
// the recipient as read (empty allowedResources means unrestricted).
func (s *PGStore) MarkAllRead(ctx context.Context, tenantID, recipientUserID string, allowedResources []string) error {
	allowedResources = nonNilResources(allowedResources)
	if _, err := s.pool.Exec(ctx, `
		UPDATE notifications SET read_at = NOW()
		WHERE tenant_id = $1 AND recipient_user_id = $2 AND read_at IS NULL
		AND (cardinality($3::text[]) = 0 OR resource = ANY($3::text[]))`,
		tenantID, recipientUserID, allowedResources); err != nil {
		return fmt.Errorf("mark all notifications read: %w", err)
	}
	return nil
}

// SaveAttachment inserts (or replaces, on the rare case of a retry)
// notification_id's attachment row, and its further files, in one
// transaction. content defaults to an empty (not NULL) byte slice when only
// a.EmailBodyHTML is set and there is no actual file, since the column is NOT
// NULL. A replace drops the files of the earlier save, so a retry never mixes
// two sets.
func (s *PGStore) SaveAttachment(ctx context.Context, notificationID string, a AttachmentInput) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin save of notification attachment %s: %w", notificationID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := saveAttachmentTx(ctx, tx, notificationID, a); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit notification attachment %s: %w", notificationID, err)
	}
	return nil
}

// saveAttachmentTx is SaveAttachment inside the caller's transaction.
func saveAttachmentTx(ctx context.Context, tx pgx.Tx, notificationID string, a AttachmentInput) error {
	content := a.Content
	if content == nil {
		content = []byte{}
	}
	options, err := json.Marshal(a.EmailOptions)
	if err != nil {
		return fmt.Errorf("encode email options for notification %s: %w", notificationID, err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO notification_attachments (notification_id, file_name, content_type, content, email_body_html, email_options)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (notification_id) DO UPDATE
			SET file_name = EXCLUDED.file_name,
			    content_type = EXCLUDED.content_type,
			    content = EXCLUDED.content,
			    email_body_html = EXCLUDED.email_body_html,
			    email_options = EXCLUDED.email_options`,
		notificationID, a.FileName, a.ContentType, content, a.EmailBodyHTML, options); err != nil {
		return fmt.Errorf("save notification attachment %s: %w", notificationID, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM notification_attachment_files WHERE notification_id = $1`, notificationID); err != nil {
		return fmt.Errorf("clear further files of notification %s: %w", notificationID, err)
	}
	for i, f := range a.MoreFiles {
		fileContent := f.Content
		if fileContent == nil {
			fileContent = []byte{}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO notification_attachment_files (notification_id, position, file_name, content_type, content)
			VALUES ($1, $2, $3, $4, $5)`,
			notificationID, i, f.FileName, f.ContentType, fileContent); err != nil {
			return fmt.Errorf("save file %d of notification %s: %w", i+2, notificationID, err)
		}
	}
	return nil
}

// GetAttachment loads notificationID's attachment, scoped to tenant like
// Get — defense in depth even though notification_id is already a
// globally-unique UUID, matching this store's existing scoping discipline.
// Returns (nil, nil) when the notification has no attachment row, which is
// the common case.
func (s *PGStore) GetAttachment(ctx context.Context, tenantID, notificationID string) (*AttachmentInput, error) {
	var a AttachmentInput
	var options []byte
	err := s.pool.QueryRow(ctx, `
		SELECT na.file_name, na.content_type, na.content, na.email_body_html, na.email_options
		FROM notification_attachments na
		JOIN notifications n ON n.id = na.notification_id
		WHERE na.notification_id = $1 AND n.tenant_id = $2`,
		notificationID, tenantID).Scan(&a.FileName, &a.ContentType, &a.Content, &a.EmailBodyHTML, &options)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get notification attachment %s: %w", notificationID, err)
	}
	if len(options) > 0 {
		if err := json.Unmarshal(options, &a.EmailOptions); err != nil {
			return nil, fmt.Errorf("decode email options for notification %s: %w", notificationID, err)
		}
	}

	rows, err := s.pool.Query(ctx, `
		SELECT file_name, content_type, content FROM notification_attachment_files
		WHERE notification_id = $1 ORDER BY position`, notificationID)
	if err != nil {
		return nil, fmt.Errorf("get further files of notification %s: %w", notificationID, err)
	}
	defer rows.Close()
	for rows.Next() {
		var f AttachmentFile
		if err := rows.Scan(&f.FileName, &f.ContentType, &f.Content); err != nil {
			return nil, fmt.Errorf("scan further file of notification %s: %w", notificationID, err)
		}
		a.MoreFiles = append(a.MoreFiles, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate further files of notification %s: %w", notificationID, err)
	}
	return &a, nil
}
