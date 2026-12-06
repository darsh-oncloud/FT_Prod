/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 */
define(['N/search', 'N/file', 'N/log'], (search, file, log) => {

    const SEARCH_ID = 'customsearch_walmart_pending_files';
    const PENDING_FOLDER_ID = 1943095;
    const BATCH_SIZE = 50;
    const MAX_PENDING_FILES = 50; // if Pending has more than this, don't move anything

    const getInputData = () => {
        // Skip this run if Pending already has more than 50 files
        const pendingCount = search.create({
            type: 'file',
            filters: [['folder', 'anyof', PENDING_FOLDER_ID]]
        }).runPaged().count;

        if (pendingCount > MAX_PENDING_FILES) {
            log.audit('Skipped', `Pending folder has ${pendingCount} file(s) (more than ${MAX_PENDING_FILES}) - nothing moved this run`);
            return [];
        }

        const results = search.load({ id: SEARCH_ID }).run().getRange({ start: 0, end: BATCH_SIZE });
        const fileIds = results.map((r) => r.id);
        log.audit('getInputData', `${fileIds.length} file(s) to move`);
        return fileIds;
    };

    const map = (context) => {
        const fileId = context.value;
        try {
            const f = file.load({ id: fileId });
            f.folder = PENDING_FOLDER_ID;
            f.save();
            log.audit('Moved', `${f.name} (${fileId}) -> Pending`);
        } catch (e) {
            log.error(`Move failed - file ${fileId}`, e.message);
        }
    };

    const summarize = (summary) => {
        summary.mapSummary.errors.iterator().each((key, err) => {
            log.error(`Map error ${key}`, err);
            return true;
        });
        log.audit('Done', `Usage: ${summary.usage}`);
    };

    return { getInputData, map, summarize };
});