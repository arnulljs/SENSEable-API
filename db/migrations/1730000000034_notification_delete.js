// 1730000000034_notification_delete.js
// Deleting notifications from the Notifications page.
//
//   notifications.deleted_at   set when an operator deletes a notification;
//                              reads skip such rows. A mark rather than a
//                              DELETE so the deletion can be carried to the
//                              other tier: the sync worker copies read and
//                              deleted state both ways by event_uid
//                              (scripts/sync.js, syncNotificationState).
//
// Additive only. Run on the cloud database FIRST, then the on-site one.
export const up = (pgm) => {
  pgm.sql(`
    ALTER TABLE notifications ADD COLUMN IF NOT EXISTS deleted_at timestamptz;
    COMMENT ON COLUMN notifications.deleted_at IS
      'When an operator deleted it from the Notifications page; NULL = shown. Synced both ways by event_uid.';
  `);
};

export const down = (pgm) => {
  pgm.sql('ALTER TABLE notifications DROP COLUMN IF EXISTS deleted_at;');
};
