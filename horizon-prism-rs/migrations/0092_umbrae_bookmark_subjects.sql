-- Hidden bookmarks by subject: `viewer.bookmarked` on hidden post views,
-- and `getBookmarks` keeping the newest bookmark of each subject.
CREATE INDEX IF NOT EXISTS private_space_records_bookmark_subject ON private_space_records (space_id, reply_parent, rkey COLLATE "C" DESC) WHERE checked = 'bookmark';
