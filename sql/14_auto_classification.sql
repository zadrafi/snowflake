-- =============================================================================
-- 14_auto_classification.sql — Document classification + pipeline wiring
-- Requires: 02, 06, 09_document_types already run. Untested draft.
-- AI_CLASSIFY on documents is Preview and needs CORTEX_ENABLED_CROSS_REGION
-- (set in 01a_setup_prereqs.sql).
-- =============================================================================
USE ROLE AI_EXTRACT_APP;
USE DATABASE AI_EXTRACT_POC;
USE SCHEMA DOCUMENTS;
USE WAREHOUSE AI_EXTRACT_WH;

-- ---------------------------------------------------------------------------
-- Columns the app reads (pages/4_Admin.py, pages/home.py)
-- ---------------------------------------------------------------------------
ALTER TABLE RAW_DOCUMENTS ADD COLUMN IF NOT EXISTS classified_doc_type       VARCHAR;
ALTER TABLE RAW_DOCUMENTS ADD COLUMN IF NOT EXISTS classification_method     VARCHAR DEFAULT 'PENDING'; -- PENDING | AI_CLASSIFY | FAILED
ALTER TABLE RAW_DOCUMENTS ADD COLUMN IF NOT EXISTS classification_confidence FLOAT;   -- NULL: AI_CLASSIFY returns no score
ALTER TABLE RAW_DOCUMENTS ADD COLUMN IF NOT EXISTS classified_at             TIMESTAMP_NTZ;

ALTER TABLE DOCUMENT_TYPE_CONFIG ADD COLUMN IF NOT EXISTS auto_generated      BOOLEAN DEFAULT FALSE;
ALTER TABLE DOCUMENT_TYPE_CONFIG ADD COLUMN IF NOT EXISTS needs_review        BOOLEAN DEFAULT FALSE;
ALTER TABLE DOCUMENT_TYPE_CONFIG ADD COLUMN IF NOT EXISTS generated_from_file VARCHAR;

-- Audit log; inserting from the stream is what advances its offset
CREATE TABLE IF NOT EXISTS PIPELINE_STREAM_LOG (
    file_name  VARCHAR,
    seen_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ---------------------------------------------------------------------------
-- SP_REGISTER_STAGED_FILES: register new PDFs as UNCLASSIFIED
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_REGISTER_STAGED_FILES()
    RETURNS VARCHAR
    LANGUAGE SQL
    EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER STAGE DOCUMENT_STAGE REFRESH;
    INSERT INTO RAW_DOCUMENTS (file_name, file_path, doc_type, classification_method, file_size_bytes)
    SELECT d.relative_path,
           '@DOCUMENT_STAGE/' || d.relative_path,
           'UNCLASSIFIED',
           'PENDING',
           d.size
    FROM DIRECTORY(@DOCUMENT_STAGE) d
    WHERE LOWER(d.relative_path) LIKE '%.pdf'
      AND NOT STARTSWITH(d.relative_path, '_test_')          -- Admin test uploads
      AND NOT EXISTS (SELECT 1 FROM RAW_DOCUMENTS r WHERE r.file_name = d.relative_path);
    RETURN 'Registered ' || SQLROWCOUNT || ' file(s)';
END;
$$;

-- ---------------------------------------------------------------------------
-- SP_CLASSIFY_DOCUMENT: classify one file; provision a config row for new types
--   P_FORCE = TRUE  (Admin "Reclassify"): always overwrite doc_type
--   P_FORCE = FALSE (batch): only overwrite doc_type when it isn't an active
--                   type (e.g. UNCLASSIFIED), so a type picked on Process New wins
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_CLASSIFY_DOCUMENT(P_FILE_NAME VARCHAR, P_FORCE BOOLEAN DEFAULT TRUE)
    RETURNS VARCHAR
    LANGUAGE SQL
    EXECUTE AS CALLER
AS
$$
DECLARE
    v_labels  ARRAY;
    v_result  VARIANT;
    v_label   VARCHAR;
    v_err     VARCHAR;
    v_active  INT;
BEGIN
    SELECT ARRAY_APPEND(ARRAY_AGG(doc_type) WITHIN GROUP (ORDER BY doc_type), 'OTHER')
      INTO :v_labels
      FROM DOCUMENT_TYPE_CONFIG
     WHERE active = TRUE;

    SELECT AI_CLASSIFY(
               TO_FILE('@DOCUMENT_STAGE', :P_FILE_NAME),
               :v_labels,
               {'task_description': 'Identify the type of this business document. Answer OTHER if no label fits.'},
               TRUE)
      INTO :v_result;

    v_label := v_result:value:labels[0]::VARCHAR;
    IF (v_label IS NULL) THEN
        v_err := COALESCE(v_result:error::VARCHAR, 'no label returned');
        UPDATE RAW_DOCUMENTS
           SET classification_method = 'FAILED',
               classified_at         = CURRENT_TIMESTAMP(),
               extraction_error      = 'classify: ' || :v_err
         WHERE file_name = :P_FILE_NAME;
        RETURN 'FAILED ' || P_FILE_NAME || ': ' || v_err;
    END IF;

    -- New type: ask AI_EXTRACT for a short name, provision a generic config
    IF (v_label = 'OTHER') THEN
        SELECT TRIM(UPPER(REGEXP_REPLACE(
                   AI_EXTRACT(TO_FILE('@DOCUMENT_STAGE', :P_FILE_NAME),
                              {'doc_type': 'What kind of business document is this? Answer in one to three words, for example purchase order.'}
                   ):response:doc_type::VARCHAR,
                   '[^A-Za-z0-9]+', '_')), '_')
          INTO :v_label;
        IF (v_label IS NULL OR v_label = '') THEN
            v_label := 'UNKNOWN_DOCUMENT';
        END IF;

        INSERT INTO DOCUMENT_TYPE_CONFIG (
            doc_type, display_name, extraction_prompt, field_labels, review_fields,
            active, auto_generated, needs_review, generated_from_file)
        SELECT :v_label,
               INITCAP(REPLACE(:v_label, '_', ' ')),
               'Extract the following fields: sender, document_number, reference, document_date, due_date, terms, recipient, subtotal, tax, total. Return dates as YYYY-MM-DD and amounts as plain numbers.',
               PARSE_JSON('{"field_1":"Sender","field_2":"Document Number","field_3":"Reference","field_4":"Document Date","field_5":"Due Date","field_6":"Terms","field_7":"Recipient","field_8":"Subtotal","field_9":"Tax","field_10":"Total","sender_label":"Sender","amount_label":"Total","date_label":"Document Date","reference_label":"Doc #","secondary_ref_label":"Ref"}'),
               PARSE_JSON('{"correctable":["sender","document_number","reference","document_date","due_date","terms","recipient","subtotal","tax","total"],"types":{"sender":"VARCHAR","document_number":"VARCHAR","reference":"VARCHAR","document_date":"DATE","due_date":"DATE","terms":"VARCHAR","recipient":"VARCHAR","subtotal":"NUMBER","tax":"NUMBER","total":"NUMBER"}}'),
               TRUE, TRUE, TRUE, :P_FILE_NAME
        WHERE NOT EXISTS (SELECT 1 FROM DOCUMENT_TYPE_CONFIG WHERE doc_type = :v_label);
    END IF;

    -- Is the file's current doc_type an active type?
    SELECT COUNT(*) INTO :v_active
      FROM RAW_DOCUMENTS r
      JOIN DOCUMENT_TYPE_CONFIG c ON c.doc_type = r.doc_type AND c.active = TRUE
     WHERE r.file_name = :P_FILE_NAME;

    UPDATE RAW_DOCUMENTS
       SET classified_doc_type       = :v_label,
           classification_method     = 'AI_CLASSIFY',
           classification_confidence = NULL,
           classified_at             = CURRENT_TIMESTAMP(),
           doc_type                  = IFF(:P_FORCE OR :v_active = 0, :v_label, doc_type)
     WHERE file_name = :P_FILE_NAME;

    RETURN P_FILE_NAME || ' -> ' || v_label;
END;
$$;

-- ---------------------------------------------------------------------------
-- SP_CLASSIFY_UNCLASSIFIED: classify every unextracted, unclassified file
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_CLASSIFY_UNCLASSIFIED()
    RETURNS VARCHAR
    LANGUAGE SQL
    EXECUTE AS CALLER
AS
$$
DECLARE
    n INT DEFAULT 0;
    c CURSOR FOR
        SELECT file_name FROM RAW_DOCUMENTS
        WHERE extracted = FALSE AND classified_doc_type IS NULL;
BEGIN
    FOR rec IN c DO
        LET f VARCHAR := rec.file_name;
        CALL SP_CLASSIFY_DOCUMENT(:f, FALSE);
        n := n + 1;
    END FOR;
    RETURN 'Classified ' || n || ' document(s)';
END;
$$;

-- ---------------------------------------------------------------------------
-- SP_CLASSIFY_AND_EXTRACT: consume stream -> classify -> extract
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_CLASSIFY_AND_EXTRACT()
    RETURNS VARCHAR
    LANGUAGE SQL
    EXECUTE AS CALLER
AS
$$
DECLARE
    c_msg VARCHAR;
    e_msg VARCHAR;
BEGIN
    -- Reading the stream in DML advances its offset, so the task goes quiet
    INSERT INTO PIPELINE_STREAM_LOG (file_name)
        SELECT file_name FROM RAW_DOCUMENTS_STREAM;
    CALL SP_CLASSIFY_UNCLASSIFIED() INTO :c_msg;
    CALL SP_EXTRACT_BY_DOC_TYPE('ALL') INTO :e_msg;
    RETURN c_msg || ' | ' || e_msg;
END;
$$;

-- ---------------------------------------------------------------------------
-- Repoint the task (06_automate's version calls the invoice-only proc and
-- never consumes the stream)
-- ---------------------------------------------------------------------------
ALTER TASK IF EXISTS EXTRACT_NEW_DOCUMENTS_TASK SUSPEND;
CREATE OR REPLACE TASK EXTRACT_NEW_DOCUMENTS_TASK
    WAREHOUSE = AI_EXTRACT_WH
    SCHEDULE  = '5 MINUTE'
    COMMENT   = 'Classify + extract newly registered documents'
    WHEN SYSTEM$STREAM_HAS_DATA('RAW_DOCUMENTS_STREAM')
AS
    CALL SP_CLASSIFY_AND_EXTRACT();
ALTER TASK EXTRACT_NEW_DOCUMENTS_TASK RESUME;
