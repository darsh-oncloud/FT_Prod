/**
 * @NApiVersion 2.1
 * @NScriptType Suitelet
 *
 * Documents (load / order images) Suitelet — eXtendFiles + private S3 bucket
 *
 *   GET ?action=search&type=po|so&q=<number>
 *       -> { matches: [{ id, type, number, date }] }
 *
 *   GET ?action=images&type=po|so&id=<internalId>
 *       -> { transaction, images: [{ id, name, sizeKb, isImage, source, thumb, url, download }], truncated }
 *          thumb / url / download are short-lived presigned S3 links.
 *
 * ACCESS RULES (always evaluated server-side; the customer comes from the JWT):
 *   SO   : the Sales Order's customer must equal the logged-in customer.
 *   Load : a Purchase Order is visible if ANY Sales Order in its related-sales-orders
 *          multi-select belongs to the logged-in customer.
 *   Files: only eXtendFiles records whose File Type (Custom) is in the
 *          "Customer-visible file types" script parameter are ever returned.
 *
 * SCRIPT PARAMETERS (create on the script record, set values on the deployment):
 *   custscript_portal_docs_types         Multiple Select, List/Record = the eXtendFiles
 *                                        file-type list. Pick "Loaded Pallet" (add more later).
 *   custscript_portal_docs_signer_url    Free-Form Text. The Lambda Function URL.
 *   custscript_portal_docs_signer_secret Free-Form Text. Shared secret the Lambda checks.
 *   custscript_portal_docs_ttl           Integer (optional). Link lifetime in seconds. Default 900.
 *
 * Deploy with "Available Without Login". Set "Execute as Role" to a role that can
 * read Purchase Orders, Sales Orders and the eXtendFiles record.
 */
define(['N/search', 'N/https', 'N/runtime', 'N/crypto', 'N/encode', 'N/log'],
function(search, https, runtime, crypto, encode, log) {

    /* ─── CONFIG ───────────────────────────────────────────── */
    var JWT_SECRET     = 'S9EXzfpzB2MI+BbpRHZFMdALgSU8POz/6UWsbSHh'; // same value as the other Suitelets
    var ALLOWED_ORIGIN = 'https://ui5zqcevk4lmd7g72rky357gj40joamj.lambda-url.us-east-2.on.aws/';

    // Multi-select field on the Purchase Order listing its related Sales Orders
    var PO_RELATED_SO_FIELD = 'custbody_related_sales_orders';  // <-- your field ID

    // Only URLs in this bucket are ever signed
    var S3_BUCKET = 'netsuit-extendxfiles';

    // eXtendFiles record + fields
    var REC = {
        type:     'customrecord_extend_files_aut',
        po:       'custrecord_extfile_po_pref',
        so:       'custrecord_extfile_so_pref',
        fileType: 'custrecord_extfile_type_custlist',
        name:     'custrecord_extfile_filename',
        size:     'custrecord_extfile_file_size',       // bytes
        url:      'custrecord_extfile_link',            // original file URL
        thumb:    'custrecord_extend_files_thmbnail',   // thumbnail URL
        sysType:  'custrecord_extfile_type_system',     // e.g. image/jpeg
        deleted:  'custrecord_extfile_fc_file_deleted'
    };

    // Script parameter IDs
    var P_TYPES = 'custscript_portal_docs_types';
    var P_URL   = 'custscript_portal_docs_signer_url';
    var P_KEY   = 'custscript_portal_docs_signer_secret';
    var P_TTL   = 'custscript_portal_docs_ttl';

    // When a customer opens a Sales Order, also show images on any PO that lists
    // that SO as related. A shared load means one customer sees the PO's photos
    // even if they also cover another customer's freight.
    var SO_INCLUDES_LINKED_PO_IMAGES = true;

    var MAX_IMAGES = 500;

    /* ─── ENTRY POINT ──────────────────────────────────────── */
    function onRequest(context) {
        setCORSHeaders(context);
        if (context.request.method === 'OPTIONS') { context.response.write('{}'); return; }
        if (context.request.method !== 'GET')     { writeError(context, 405, 'Method not allowed'); return; }

        var jwt = validateJWT(context);
        if (!jwt || !jwt.customer_id || !jwt.contact_id) {
            writeError(context, 401, 'Unauthorized');
            return;
        }
        var customerId = String(jwt.customer_id);
        var p = context.request.parameters;

        try {
            if (!isContactActive(jwt.contact_id)) { writeError(context, 401, 'Unauthorized'); return; }
            if (p.action === 'search') { handleSearch(context, p, customerId); return; }
            if (p.action === 'images') { handleImages(context, p, customerId); return; }
            writeError(context, 400, 'Unknown action');
        } catch (e) {
            log.error({ title: 'Documents Suitelet error', details: e.message + '\n' + e.stack });
            writeError(context, 500, 'Images are temporarily unavailable.');
        }
    }

    /* ─── SEARCH ───────────────────────────────────────────── */
    function handleSearch(context, p, customerId) {
        var type = String(p.type || '');
        var q    = String(p.q || '').trim();

        if (type !== 'po' && type !== 'so') { writeError(context, 400, 'Invalid search type'); return; }
        if (!q || q.length > 40 || !/^[A-Za-z0-9 #\-_.\/]+$/.test(q)) {
            writeError(context, 400, 'Please enter a valid number.');
            return;
        }
        var matches = (type === 'po') ? findPOs(q, customerId) : findSOs(q, customerId);
        // "Not found" and "not yours" look identical on purpose
        context.response.write(JSON.stringify({ matches: matches }));
    }

    function findPOs(number, customerId) {
        var out = [];
        search.create({
            type: search.Type.PURCHASE_ORDER,
            filters: [['mainline', 'is', 'T'], 'AND', ['tranid', 'is', number]],
            columns: ['tranid', 'trandate', PO_RELATED_SO_FIELD]
        }).run().getRange({ start: 0, end: 10 }).forEach(function(r) {
            var soIds = splitIds(r.getValue(PO_RELATED_SO_FIELD));
            if (soIds.length && customerOwnsAnySO(soIds, customerId)) {
                out.push({ id: r.id, type: 'po', number: r.getValue('tranid'), date: r.getValue('trandate') });
            }
        });
        return out;
    }

    function findSOs(number, customerId) {
        var out = [];
        search.create({
            type: search.Type.SALES_ORDER,
            filters: [
                ['mainline', 'is', 'T'], 'AND',
                ['tranid', 'is', number], 'AND',
                ['entity', 'anyof', customerId]
            ],
            columns: ['tranid', 'trandate']
        }).run().getRange({ start: 0, end: 10 }).forEach(function(r) {
            out.push({ id: r.id, type: 'so', number: r.getValue('tranid'), date: r.getValue('trandate') });
        });
        return out;
    }

    /* ─── IMAGES FOR ONE TRANSACTION ───────────────────────── */
    function handleImages(context, p, customerId) {
        var type = String(p.type || '');
        var id   = String(p.id || '');
        if ((type !== 'po' && type !== 'so') || !/^\d+$/.test(id)) {
            writeError(context, 400, 'Invalid request');
            return;
        }

        // Re-check access on EVERY call; never trust an id the browser sends
        var txnIds = [id];
        var header;

        if (type === 'po') {
            var po = lookupPO(id);
            if (!po || !customerOwnsAnySO(po.soIds, customerId)) { writeError(context, 403, 'Not available'); return; }
            header = { type: 'po', number: po.number, date: po.date };
        } else {
            var so = lookupOwnedSO(id, customerId);
            if (!so) { writeError(context, 403, 'Not available'); return; }
            header = { type: 'so', number: so.number, date: so.date };
            if (SO_INCLUDES_LINKED_PO_IMAGES) txnIds = txnIds.concat(findLinkedPOIds(id));
        }

        var result;
        try {
            result = getImages(txnIds);
        } catch (e) {
            log.error({ title: 'Image signing failed', details: e.message });
            writeError(context, 502, 'Images are temporarily unavailable. Please try again shortly.');
            return;
        }
        context.response.write(JSON.stringify({
            transaction: header,
            images:      result.images,
            truncated:   result.truncated
        }));
    }

    function lookupPO(id) {
        var r = search.create({
            type: search.Type.PURCHASE_ORDER,
            filters: [['mainline', 'is', 'T'], 'AND', ['internalid', 'anyof', id]],
            columns: ['tranid', 'trandate', PO_RELATED_SO_FIELD]
        }).run().getRange({ start: 0, end: 1 });
        if (!r.length) return null;
        return {
            number: r[0].getValue('tranid'),
            date:   r[0].getValue('trandate'),
            soIds:  splitIds(r[0].getValue(PO_RELATED_SO_FIELD))
        };
    }

    function lookupOwnedSO(id, customerId) {
        var r = search.create({
            type: search.Type.SALES_ORDER,
            filters: [
                ['mainline', 'is', 'T'], 'AND',
                ['internalid', 'anyof', id], 'AND',
                ['entity', 'anyof', customerId]
            ],
            columns: ['tranid', 'trandate']
        }).run().getRange({ start: 0, end: 1 });
        if (!r.length) return null;
        return { number: r[0].getValue('tranid'), date: r[0].getValue('trandate') };
    }

    function findLinkedPOIds(soId) {
        return search.create({
            type: search.Type.PURCHASE_ORDER,
            filters: [['mainline', 'is', 'T'], 'AND', [PO_RELATED_SO_FIELD, 'anyof', soId]],
            columns: ['internalid']
        }).run().getRange({ start: 0, end: 50 }).map(function(r) { return r.id; });
    }

    function customerOwnsAnySO(soIds, customerId) {
        if (!soIds || !soIds.length) return false;
        return search.create({
            type: search.Type.SALES_ORDER,
            filters: [
                ['mainline', 'is', 'T'], 'AND',
                ['internalid', 'anyof', soIds], 'AND',
                ['entity', 'anyof', customerId]
            ],
            columns: ['internalid']
        }).run().getRange({ start: 0, end: 1 }).length > 0;
    }

    /* ─── eXtendFiles RECORDS → SIGNED LINKS ───────────────── */
    function getImages(txnIds) {
        // Fail CLOSED: with no visible file types configured, show nothing
        var typeIds = allowedTypeIds();
        if (!typeIds.length) {
            log.error({ title: 'Documents', details: 'Script parameter ' + P_TYPES + ' is empty; returning no files.' });
            return { images: [], truncated: false };
        }

        var parentFilters = [[REC.po, 'anyof', txnIds], 'OR', [REC.so, 'anyof', txnIds]];
        var rows = search.create({
            type: REC.type,
            filters: [
                ['isinactive', 'is', 'F'], 'AND',
                [REC.deleted, 'is', 'F'], 'AND',
                [REC.fileType, 'anyof', typeIds], 'AND',
                parentFilters
            ],
            columns: [REC.name, 'name', REC.size, REC.url, REC.thumb, REC.sysType, REC.po, REC.so]
        }).run().getRange({ start: 0, end: MAX_IMAGES + 1 });

        var truncated = rows.length > MAX_IMAGES;
        if (truncated) rows = rows.slice(0, MAX_IMAGES);

        // Build the list, dropping duplicates (the app can link one file to several records)
        var seen = {}, items = [];
        rows.forEach(function(r) {
            var key = s3KeyFromUrl(r.getValue(REC.url));
            if (!key || seen[key]) return;
            seen[key] = true;

            var sysType = String(r.getValue(REC.sysType) || '');
            var isImage = /^image\/(jpe?g|png|gif|bmp|tiff|webp)$/i.test(sysType);
            items.push({
                id:       r.id,
                key:      key,
                thumbKey: isImage ? s3KeyFromUrl(r.getValue(REC.thumb)) : null,
                name:     r.getValue(REC.name) || r.getValue('name') || ('file-' + r.id),
                sizeKb:   Math.round((parseFloat(r.getValue(REC.size)) || 0) / 1024),
                isImage:  isImage,
                source:   r.getText(REC.po) || r.getText(REC.so) || ''
            });
        });
        if (!items.length) return { images: [], truncated: false };

        var links = signLinks(items);

        var images = items.filter(function(it) { return links[it.id] && links[it.id].view; }).map(function(it) {
            var l = links[it.id];
            return {
                id:       it.id,
                name:     it.name,
                sizeKb:   it.sizeKb,
                isImage:  it.isImage,
                source:   it.source,
                thumb:    l.thumb || '',
                url:      l.view,
                download: l.download || l.view
            };
        });
        images.sort(function(a, b) { return a.name.localeCompare(b.name, undefined, { numeric: true }); });
        return { images: images, truncated: truncated };
    }

    // Ask the Lambda for presigned links. It signs only keys under its configured prefix.
    function signLinks(items) {
        var res = https.post({
            url:     param(P_URL),
            headers: { 'Content-Type': 'application/json', 'x-portal-secret': param(P_KEY) },
            body:    JSON.stringify({
                ttl:   ttl(),
                items: items.map(function(it) {
                    return { id: String(it.id), key: it.key, thumbKey: it.thumbKey, name: it.name };
                })
            })
        });
        if (res.code !== 200) throw new Error('Signer returned HTTP ' + res.code);
        return JSON.parse(res.body).urls || {};
    }

    // https://<bucket>.s3[.region].amazonaws.com/<key>  ->  <key>  (null if not our bucket)
    function s3KeyFromUrl(u) {
        var m = /^https:\/\/([a-z0-9][a-z0-9.\-]*)\.s3(?:[.\-][a-z0-9\-]+)?\.amazonaws\.com\/([^?#]+)/i
            .exec(String(u || '').trim());
        if (!m || m[1].toLowerCase() !== S3_BUCKET) return null;
        var key;
        try { key = decodeURIComponent(m[2]); } catch (e) { return null; }
        return key.indexOf('..') === -1 ? key : null;
    }

    /* ─── PARAMETERS & HELPERS ─────────────────────────────── */
    function param(name) { return runtime.getCurrentScript().getParameter({ name: name }); }

    // Multi-select parameters can arrive as an array or a delimited string
    function allowedTypeIds() {
        var v = param(P_TYPES);
        var arr = Array.isArray(v) ? v : String(v || '').split(/[\u0005,;\s]+/);
        return arr.map(function(s) { return String(s).trim(); }).filter(function(s) { return /^\d+$/.test(s); });
    }

    function ttl() {
        var t = parseInt(param(P_TTL), 10);
        return (t >= 60 && t <= 3600) ? t : 900;
    }

    function splitIds(v) {
        return String(v || '').split(',').map(function(s) { return s.trim(); }).filter(Boolean);
    }

    function isContactActive(contactId) {
        var f = search.lookupFields({ type: search.Type.CONTACT, id: contactId, columns: ['isinactive'] });
        return !(f.isinactive === true || f.isinactive === 'T');
    }

    /* ─── JWT VALIDATION (same as the other Suitelets) ─────── */
    function validateJWT(context) {
        try {
            var authHeader = context.request.headers['Authorization'] ||
                             context.request.headers['authorization'] || '';
            if (!authHeader.startsWith('Bearer ')) return null;

            var token = authHeader.replace('Bearer ', '').trim();
            var parts = token.split('.');
            if (parts.length !== 3) return null;

            var hmac = crypto.createHmac({
                algorithm: crypto.HashAlg.SHA256,
                key: crypto.createSecretKey({ secret: JWT_SECRET, encoding: encode.Encoding.UTF_8 })
            });
            hmac.update({ input: parts[0] + '.' + parts[1] });
            var expectedSig = hmac.digest({ outputEncoding: encode.Encoding.BASE_64_URL_SAFE });
            if (!constantTimeEqual(parts[2], expectedSig)) return null;

            var decoded = encode.convert({
                string:         parts[1],
                inputEncoding:  encode.Encoding.BASE_64_URL_SAFE,
                outputEncoding: encode.Encoding.UTF_8
            });
            var parsed = JSON.parse(decoded);
            if (!parsed.exp || Math.floor(Date.now() / 1000) > parsed.exp) return null;
            return parsed;
        } catch (e) {
            log.error({ title: 'JWT validation error', details: e.message });
            return null;
        }
    }

    function constantTimeEqual(a, b) {
        a = String(a); b = String(b);
        if (a.length !== b.length) return false;
        var r = 0;
        for (var i = 0; i < a.length; i++) r |= a.charCodeAt(i) ^ b.charCodeAt(i);
        return r === 0;
    }

    function setCORSHeaders(context) {
        context.response.setHeader({ name: 'Access-Control-Allow-Origin',  value: ALLOWED_ORIGIN });
        context.response.setHeader({ name: 'Access-Control-Allow-Methods', value: 'GET, OPTIONS' });
        context.response.setHeader({ name: 'Access-Control-Allow-Headers', value: 'Authorization, Content-Type' });
        context.response.setHeader({ name: 'Content-Type',                 value: 'application/json' });
    }

    function writeError(context, code, message) {
        context.response.setHeader({ name: 'X-Status-Code', value: String(code) });
        context.response.write(JSON.stringify({ error: message }));
    }

    return { onRequest: onRequest };
});
