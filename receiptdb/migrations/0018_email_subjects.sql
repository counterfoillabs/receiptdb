-- 0.6: a data subject's email form folds its case (decision 36, finding AV-4). `person:<email>` and `user:<email>`
-- (an `@` in the identifier) are stored lowercased from 0.6 on, and every entry (an erasure, a hold, the right of
-- access, the DSR target) folds the identifier it is given, so a request spelt as the DSR platform's system of record
-- spells the address reaches what a writer spelt otherwise. This folds what was written before.
--
-- Content sealed under a spelling (Enterprise crypto-shredding) names that spelling's key by its digest: the digests are
-- kept in `subject_spellings`, beside the folded identifier, for the subject's erasure to destroy those keys with its
-- own and delete the rows. Only sealed records' spellings are kept; the table is empty on a ledger that seals nothing.
--
-- Locks: the rows of `records` holding such an identifier, and of `holds` and `held_erasures` naming one, while each is
-- rewritten (one statement each); a ledger whose writers lowercased already rewrites nothing.
CREATE TABLE IF NOT EXISTS subject_spellings (
    subject text NOT NULL,  -- the folded identifier
    digest  text NOT NULL,  -- SHA-256 (hex) of an earlier spelling: what sealed envelopes name its key by
    PRIMARY KEY (subject, digest)
);
INSERT INTO subject_spellings (subject, digest)
SELECT DISTINCT lower(s), encode(sha256(convert_to(s, 'UTF8')), 'hex')
FROM records, unnest(subjects) s
WHERE s ~ '^(person|user):' AND strpos(s, '@') > 0 AND s <> lower(s) AND payload LIKE 'enc:v1:%'
ON CONFLICT DO NOTHING;
UPDATE records SET subjects = (
    SELECT array_agg(f ORDER BY f COLLATE "C") FROM (
        SELECT DISTINCT CASE WHEN s ~ '^(person|user):' AND strpos(s, '@') > 0 THEN lower(s) ELSE s END AS f
        FROM unnest(subjects) s) folded)
WHERE subjects <> '{}' AND EXISTS (SELECT 1 FROM unnest(subjects) s
                                   WHERE s ~ '^(person|user):' AND strpos(s, '@') > 0 AND s <> lower(s));
UPDATE holds SET subject = lower(subject)
WHERE subject ~ '^(person|user):' AND strpos(subject, '@') > 0 AND subject <> lower(subject);
UPDATE held_erasures SET subject = lower(subject)
WHERE subject ~ '^(person|user):' AND strpos(subject, '@') > 0 AND subject <> lower(subject);
