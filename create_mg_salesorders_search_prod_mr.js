/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 */
/**
 * One-time migration script — creates the
 * "[CELIGO] PO Stops for Appointments" saved search in the target account.
 *
 * NOTE: This only migrates the search definition (filters/columns/joins).
 * It does NOT migrate the "customrecord_ft_ship_stop" record type itself,
 * or any of its fields (custrecord_ft_ship_*, custbody_ft_tran_scac_code,
 * custbodycustbody_ft_pronumber, etc.) — those must already exist in
 * Production with the same IDs, or search.create() will throw an
 * "invalid search column/filter" error in getInputData.
 */

define(["N/search", "N/log"], function (search, log) {
  function getInputData() {
    var customrecord_ft_ship_stopSearchObj = search.create({
      type: "customrecord_ft_ship_stop",
      filters: [
        ["custrecord_ft_ship_type", "anyof", "1"],
        "AND",
        ["custrecord_ft_shipstop_related_grs", "noneof", "@NONE@"],
        "AND",
        ["custrecord_ft_ship_po.mainline", "is", "T"],
        "AND",
        ["created", "within", "today"],
      ],
      columns: [
        search.createColumn({ name: "externalid", label: "External ID" }),
        search.createColumn({ name: "custrecord_ft_ship_refid", label: "Stop Reference ID" }),
        search.createColumn({ name: "name", label: "Name" }),
        search.createColumn({
          name: "tranid",
          join: "CUSTRECORD_FT_SHIP_PO",
          label: "PO#",
        }),
        search.createColumn({ name: "custrecord_ft_ship_loccode", label: "Location Code" }),
        search.createColumn({ name: "custrecord_ft_ship_locname", label: "Location Name" }),
        search.createColumn({ name: "custrecord_ft_ship_add1", label: "Address 1" }),
        search.createColumn({ name: "custrecord_ft_ship_add2", label: "Address 2" }),
        search.createColumn({ name: "custrecord_ft_ship_city", label: "City" }),
        search.createColumn({ name: "custrecord_ft_ship_state", label: "State" }),
        search.createColumn({ name: "custrecord_ft_ship_zip", label: "Zip Code" }),
        search.createColumn({ name: "custrecord_ft_ship_country", label: "Country Code" }),
        search.createColumn({ name: "custrecord_ft_ship_appt", label: "Appt Date" }),
        search.createColumn({
          name: "formulatext",
          formula: "to_char({custrecord_ft_ship_appt},'YYYYMMDD')",
          label: "Formatted Date",
        }),
        search.createColumn({ name: "custrecord_ft_shipstop_apptime", label: "Appt Time" }),
        search.createColumn({
          name: "formulatext",
          formula: "TO_CHAR({custrecord_ft_shipstop_apptime}, 'HH24MI')",
          label: "Formatted Time",
        }),
        search.createColumn({ name: "custrecord_ft_shipstop_apptnum", label: "Appointment Number" }),
        search.createColumn({ name: "custrecord_ft_shipstop_related_grs", label: "Consolidated GRS" }),
        search.createColumn({
          name: "internalid",
          join: "CUSTRECORD_FT_SHIP_PO",
          label: "PO Internal ID",
        }),
        search.createColumn({
          name: "custbody_ft_tran_scac_code",
          join: "CUSTRECORD_FT_SHIP_PO",
          label: "SCAC Code",
        }),
        search.createColumn({
          name: "custbodycustbody_ft_pronumber",
          join: "CUSTRECORD_FT_SHIP_PO",
          label: "PRO Number",
        }),
      ],
    });

    // Set the same script ID / title so it lines up with the sandbox version.
    // NOTE: if a saved search with this scriptId already exists in Production,
    // .save() will overwrite it. If you want a brand-new record instead,
    // remove the .id line below and let NetSuite assign a fresh scriptId.
    customrecord_ft_ship_stopSearchObj.id = "customsearch1788546645329";
    customrecord_ft_ship_stopSearchObj.title = "[CELIGO] PO Stops for Appointments";

    var newSearchId = customrecord_ft_ship_stopSearchObj.save();
    log.audit("Saved search created/updated in Production", {
      internalId: newSearchId,
      scriptId: customrecord_ft_ship_stopSearchObj.id,
      title: customrecord_ft_ship_stopSearchObj.title,
    });

    // Nothing to map/reduce over — this is a one-shot provisioning action.
    return [];
  }

  function map(context) {
    // Not used.
  }

  function reduce(context) {
    // Not used.
  }

  function summarize(summary) {
    if (summary.inputSummary.error) {
      log.error("getInputData failed", summary.inputSummary.error);
    } else {
      log.audit("Migration script finished", "Check the getInputData audit log above for the new search's internal ID.");
    }
  }

  return {
    getInputData: getInputData,
    map: map,
    reduce: reduce,
    summarize: summarize,
  };
});