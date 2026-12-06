/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 *
 * Moves up to 50 files per run from the Processed folder back to the Pending folder.
 * Files come from the saved search customsearch_walmart_pending_files.
 */
define(['N/search', 'N/file', 'N/log'], (search, file, log) => {

    const SEARCH_ID = 'customsearch_walmart_pending_files';
    const PENDING_FOLDER_ID = 1943095;
    const BATCH_SIZE = 50;

    const getInputData = () => {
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