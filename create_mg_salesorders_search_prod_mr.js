/**
 * Walmart GRS - add External ID to existing records
 * CSV: column 1 = Internal ID, column 2 = External ID
 * Script parameter: custscript_grs_extid_file_id (Integer) = File Cabinet ID of the CSV
 *
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 */
define(['N/record', 'N/runtime'], (record, runtime) => {

  // NetSuite sends each line of the file to map
  const getInputData = () => ({
    type: 'file',
    id: Number(runtime.getCurrentScript().getParameter({ name: 'custscript_grs_extid_file_id' }))
  });

  const map = context => {
    const [id, extId] = context.value.replace(/["\r]/g, '').split(',');
    if (!/^\d+$/.test(id) || !extId) return; // header or blank line

    try {
      record.submitFields({
        type: 'customrecord_ft_walmart_grs',
        id: id,
        values: { externalid: extId }
      });
    } catch (e) {
      log.error('FAILED ' + id, extId + ' - ' + e.message);
    }
  };

  const summarize = summary => {
    if (summary.inputSummary.error) log.error('Input error', summary.inputSummary.error);
    else log.audit('DONE', 'Minutes: ' + Math.round(summary.seconds / 60));
  };

  return { getInputData, map, summarize };
});