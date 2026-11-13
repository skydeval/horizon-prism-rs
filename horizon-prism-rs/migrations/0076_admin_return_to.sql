-- Where a sign-in continues once it is done: the admin page the operator
-- was sent to sign in from. Kept only when it is a page of the admin, and
-- checked again before it is used. Setup's rows leave it empty.
ALTER TABLE admin_oauth_states ADD COLUMN return_to text;
