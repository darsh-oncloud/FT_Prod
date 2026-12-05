/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 * @NModuleScope SameAccount
 *
 * GRS_AdjMabdAudit_MR.js
 *
 * Purpose:
 *   Finds customrecord_ft_walmart_grs records whose Adjusted MABD (custrecord_ft_adj_mabd)
 *   does not match what the linked Sail record (custrecord_sail_record ->
 *   customrecord_ft_walmart_saildates_dcloc.custrecord_ft_wmsail_mabd) says it should be,
 *   and writes them to a CSV file (opens in Excel) in the File Cabinet.
 *   Only records with an EMPTY custrecord_ft_quedns_reqid are included.
 *
 *   Expected Adj MABD uses the same rule as GRS_CSVProcessing_MR.js:
 *     Sail MABD day 1=Sun ... 7=Sat -> target weekday
 *     MABD on target day            -> same date
 *     MABD 1-4 days after target    -> previous target day
 *     MABD 5-6 days after target    -> next target day
 *
 *   The CSV's first column is the record Internal ID and it has an
 *   EXPECTED_ADJ_MABD column, so it can be used with Import Assistant
 *   (Update, key = Internal ID, map EXPECTED_ADJ_MABD -> Adj MABD) after review.
 *
 * Date: set CREATED_DATE below. Only records CREATED on that one day are checked.
 * No script parameters are used.
 *
 * Output folder: OUTPUT_FOLDER_ID below. Never the GRS Pending folder.
 * If the CSV would be over ~9 MB it is split into _part1, _part2, ... files,
 * each with its own header row.
 *
 * This script only reads records. It does not change anything.
 */
define(['N/file', 'N/log', 'N/query'],
    (file, log, query) => {

        // =========================================================================
        // HARD-CODED SETTINGS - edit these
        // =========================================================================
        // Only records CREATED on this one day are checked, as 'YYYY-MM-DD'.
        const CREATED_DATE = '2026-11-11';

        const OUTPUT_FOLDER_ID = 2077055;      // where the CSV is saved
        const GRS_PENDING_FOLDER_ID = 2736865; // never write here - the GRS import MR reads it

        // NetSuite's file limit is 10 MB; stay safely under it. Bigger output is split
        // into _part1, _part2, ... files in the same folder.
        const MAX_FILE_BYTES = 9 * 1024 * 1024;
      
        // Column order of the SuiteQL SELECT below - keep both in sync.
        const COLUMNS = [
            { key: 'id',               header: 'INTERNAL_ID' },
            { key: 'name',             header: 'NAME' },
            { key: 'externalid',       header: 'EXTERNAL_ID' },
            { key: 'created',          header: 'CREATED' },
            { key: 'record_type',      header: 'APPOINTMENT_RECORD_TYPE' },
            { key: 'isinactive',       header: 'INACTIVE' },
            { key: 'customer',         header: 'CUSTOMER' },
            { key: 'vendor_number',    header: 'VENDOR_NUMBER' },
            { key: 'dc',               header: 'DC' },
            { key: 'pool',             header: 'POOL' },
            { key: 'po_numbers',       header: 'PO_NUMBERS' },
            { key: 'sail_id',          header: 'SAIL_ID' },
            { key: 'sail_name',        header: 'SAIL_NAME' },
            { key: 'sail_mabd',        header: 'SAIL_MABD_DAY' },
            { key: 'sail_mabd_text',   header: 'SAIL_MABD_DAY_TEXT' },
            { key: 'mabd',             header: 'MABD' },
            { key: 'mabd_day',         header: 'MABD_WEEKDAY' },
            { key: 'adj_saved',        header: 'CURRENT_ADJ_MABD' },
            { key: 'adj_saved_day',    header: 'CURRENT_ADJ_WEEKDAY' },
            { key: 'adj_expected',     header: 'EXPECTED_ADJ_MABD' },
            { key: 'adj_expected_day', header: 'EXPECTED_ADJ_WEEKDAY' }
        ];

        // Inner: join + weekday offset. Middle: expected date. Outer: format + filter mismatches.
        const SQL = `
            SELECT
                y.id,
                y.name,
                y.externalid,
                TO_CHAR(y.created, 'MM/DD/YYYY HH24:MI')      AS created,
                y.record_type,
                y.isinactive,
                y.customer,
                y.vendor_number,
                y.dc,
                y.pool,
                y.po_numbers,
                y.sail_id,
                y.sail_name,
                y.sail_mabd,
                y.sail_mabd_text,
                TO_CHAR(y.mabd, 'MM/DD/YYYY')                 AS mabd,
                TO_CHAR(y.mabd, 'Dy')                         AS mabd_day,
                TO_CHAR(y.adj_saved, 'MM/DD/YYYY')            AS adj_saved,
                TO_CHAR(y.adj_saved, 'Dy')                    AS adj_saved_day,
                TO_CHAR(y.adj_expected, 'MM/DD/YYYY')         AS adj_expected,
                TO_CHAR(y.adj_expected, 'Dy')                 AS adj_expected_day
            FROM (
                SELECT
                    x.*,
                    CASE WHEN x.off <= 4 THEN TRUNC(x.mabd) - x.off
                         ELSE TRUNC(x.mabd) + (7 - x.off) END AS adj_expected
                FROM (
                    SELECT
                        g.id,
                        g.name,
                        g.externalid,
                        g.created,
                        BUILTIN.DF(g.custrecord_appointment_record_type) AS record_type,
                        g.isinactive,
                        BUILTIN.DF(g.custrecord_ft_vendor)  AS customer,
                        g.custrecord_ft_vendor_number       AS vendor_number,
                        BUILTIN.DF(g.custrecord_ft_dc)      AS dc,
                        BUILTIN.DF(g.custrecord_ft_pool)    AS pool,
                        g.custrecord_po_numbers             AS po_numbers,
                        s.id                                AS sail_id,
                        s.name                              AS sail_name,
                        s.custrecord_ft_wmsail_mabd         AS sail_mabd,
                        BUILTIN.DF(s.custrecord_ft_wmsail_mabd) AS sail_mabd_text,
                        g.custrecord_ft_mabd                AS mabd,
                        g.custrecord_ft_adj_mabd            AS adj_saved,
                        MOD( (TRUNC(g.custrecord_ft_mabd) - TO_DATE('1899-12-31', 'YYYY-MM-DD'))
                             - (TO_NUMBER(s.custrecord_ft_wmsail_mabd) - 1) + 7, 7) AS off
                    FROM customrecord_ft_walmart_grs g
                    JOIN customrecord_ft_walmart_saildates_dcloc s
                          ON s.id = g.custrecord_sail_record
                    WHERE {{DATE_FIELD}} >= {{FROM_DATE}}
                      AND {{DATE_FIELD}} < {{TO_DATE}}
                      AND g.custrecord_ft_quedns_reqid IS NULL
                      AND g.custrecord_ft_mabd IS NOT NULL
                      AND s.custrecord_ft_wmsail_mabd IS NOT NULL
                ) x
            ) y
            WHERE y.adj_saved IS NULL
               OR TRUNC(y.adj_saved) <> y.adj_expected
        `;

        // =========================================================================
        // getInputData - run the SuiteQL query (M/R pages through all results)
        // Only records CREATED on CREATED_DATE.
        // =========================================================================
        const getInputData = () => {
            if (!/^\d{4}-\d{2}-\d{2}$/.test(CREATED_DATE)) {
                throw new Error(`CREATED_DATE must look like '2026-11-30', got '${CREATED_DATE}'`);
            }

            // Whole day: from 00:00 on CREATED_DATE up to (not including) 00:00 the next day.
            const dateField = 'g.created';
            const fromSql = "TO_DATE(?, 'YYYY-MM-DD')";
            const toSql = "TO_DATE(?, 'YYYY-MM-DD') + 1";
            const params = [CREATED_DATE, CREATED_DATE];
            const rangeLabel = `created on ${CREATED_DATE}`;

            const sql = SQL.split('{{DATE_FIELD}}').join(dateField)
                .replace('{{FROM_DATE}}', fromSql).replace('{{TO_DATE}}', toSql);

            // Quick counts so a 0-record run tells you which filter removed everything.
            try {
                const diag = query.runSuiteQL({
                    query: `
                        SELECT
                            COUNT(*) AS total_in_range,
                            SUM(CASE WHEN g.custrecord_ft_quedns_reqid IS NULL THEN 1 ELSE 0 END) AS reqid_empty,
                            SUM(CASE WHEN g.custrecord_ft_quedns_reqid IS NULL
                                      AND g.custrecord_sail_record IS NOT NULL THEN 1 ELSE 0 END) AS reqid_empty_with_sail,
                            SUM(CASE WHEN g.custrecord_ft_quedns_reqid IS NULL
                                      AND g.custrecord_sail_record IS NOT NULL
                                      AND g.custrecord_ft_mabd IS NOT NULL THEN 1 ELSE 0 END) AS reqid_empty_sail_mabd
                        FROM customrecord_ft_walmart_grs g
                        WHERE ${dateField} >= ${fromSql}
                          AND ${dateField} < ${toSql}`,
                    params
                }).asMappedResults()[0];
                log.audit('getInputData - records in range', `${rangeLabel} | ${JSON.stringify(diag)}`);
            } catch (e) {
                log.error('getInputData - diagnostic count failed', e.message);
            }

            return { type: 'suiteql', query: sql, params };
        };

        // =========================================================================
        // map - one invocation per wrong record: shape the row + classify the issue
        // =========================================================================
        const map = (mapContext) => {
            const values = JSON.parse(mapContext.value).values;

            const row = {};
            COLUMNS.forEach((c, i) => { row[c.key] = values[i] == null ? '' : values[i]; });

            if (!row.adj_saved) {
                row.issue = 'ADJ MABD MISSING';
            } else if (row.adj_saved_day !== row.adj_expected_day) {
                row.issue = 'WRONG WEEKDAY';
            } else {
                row.issue = 'WRONG WEEK';
            }

            mapContext.write({ key: String(row.id), value: JSON.stringify(row) });
        };

        // Pass-through so summarize gets every row from summaryContext.output.
        const reduce = (reduceContext) => {
            reduceContext.write({ key: reduceContext.key, value: reduceContext.values[0] });
        };

        // =========================================================================
        // summarize - build the CSV and save it
        // =========================================================================
        const summarize = (summaryContext) => {
            summaryContext.mapSummary.errors.iterator().each((key, error) => {
                log.error(`Map error on key ${key}`, error);
                return true;
            });
            summaryContext.reduceSummary.errors.iterator().each((key, error) => {
                log.error(`Reduce error on key ${key}`, error);
                return true;
            });

            const rows = [];
            summaryContext.output.iterator().each((key, value) => {
                rows.push(JSON.parse(value));
                return true;
            });

            // Newest records first
            rows.sort((a, b) => Number(b.id) - Number(a.id));

            const headerLine = COLUMNS.map((c) => c.header).concat(['ISSUE']).map(csvEscape).join(',');
            const dataLines = rows.map((r) =>
                COLUMNS.map((c) => r[c.key]).concat([r.issue]).map(csvEscape).join(','));

            const folderId = OUTPUT_FOLDER_ID;
            if (folderId === GRS_PENDING_FOLDER_ID) {
                throw new Error('OUTPUT_FOLDER_ID is the GRS Pending folder - pick another folder');
            }

            const now = new Date();
            const stamp = `${now.getFullYear()}${String(now.getMonth() + 1).padStart(2, '0')}`
                + `${String(now.getDate()).padStart(2, '0')}_${String(now.getHours()).padStart(2, '0')}`
                + `${String(now.getMinutes()).padStart(2, '0')}`;

            // Split into parts so no file goes over NetSuite's 10 MB limit.
            // Every part gets the header row, so each one opens / imports on its own.
            const parts = splitIntoParts(headerLine, dataLines, MAX_FILE_BYTES);
            const fileIds = [];
            parts.forEach((partLines, i) => {
                const suffix = parts.length > 1 ? `_part${i + 1}` : '';
                const outFile = file.create({
                    name: `GRS_AdjMABD_Audit_${stamp}${suffix}.csv`,
                    fileType: file.Type.CSV,
                    contents: '﻿' + partLines.join('\r\n'), // BOM so Excel reads it as UTF-8
                    folder: folderId
                });
                fileIds.push(outFile.save());
            });
            const fileId = fileIds.join(', ');

            const byIssue = {};
            rows.forEach((r) => { byIssue[r.issue] = (byIssue[r.issue] || 0) + 1; });

            log.audit('summarize - audit file(s) created',
                `${fileIds.length} file(s), id(s) ${fileId} (folder ${folderId}) | ${rows.length} record(s) with wrong Adj MABD | `
                + Object.keys(byIssue).map((k) => `${k}: ${byIssue[k]}`).join(', '));
            log.audit('summarize', `Usage: ${summaryContext.usage} | Yields: ${summaryContext.yields}`);
        };

        /**
         * Groups CSV lines into parts whose UTF-8 size stays under maxBytes.
         * Each part starts with the header line.
         */
        function splitIntoParts(headerLine, dataLines, maxBytes) {
            const headerBytes = utf8Bytes(headerLine) + 2;
            const parts = [];
            let current = [headerLine];
            let currentBytes = 3 + headerBytes; // 3 = BOM

            dataLines.forEach((line) => {
                const lineBytes = utf8Bytes(line) + 2; // + CRLF
                if (current.length > 1 && currentBytes + lineBytes > maxBytes) {
                    parts.push(current);
                    current = [headerLine];
                    currentBytes = 3 + headerBytes;
                }
                current.push(line);
                currentBytes += lineBytes;
            });
            parts.push(current); // also covers "no rows" -> one file with just the header
            return parts;
        }

        function utf8Bytes(str) {
            let bytes = 0;
            for (let i = 0; i < str.length; i++) {
                const code = str.charCodeAt(i);
                if (code < 0x80) bytes += 1;
                else if (code < 0x800) bytes += 2;
                else if (code >= 0xD800 && code <= 0xDBFF) { bytes += 4; i++; } // surrogate pair
                else bytes += 3;
            }
            return bytes;
        }

        function csvEscape(value) {
            const str = String(value == null ? '' : value);
            if (/[",\r\n]/.test(str)) {
                return `"${str.replace(/"/g, '""')}"`;
            }
            return str;
        }

        return { getInputData, map, reduce, summarize };
    });