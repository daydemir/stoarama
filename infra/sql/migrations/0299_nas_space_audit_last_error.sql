-- The API's own reason for refusing an audit's upload capability. The NAS only
-- reports its exception class (HTTPError), so the page could not name the cause.
-- Set on a refused signing, cleared by a granted one and by completion.
ALTER TABLE nas_space_audits ADD COLUMN last_error text NOT NULL DEFAULT ''
 CHECK (length(last_error)<=500);
