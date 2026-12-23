/** Share of applicable survey questions below which a state counts as leaving a lot out. */
export const LOW_REPORTING_THRESHOLD = 0.8;
/** Share at or above which a state counts as answering nearly everything. */
export const HIGH_REPORTING_THRESHOLD = 0.9;

/**
 * The survey whose question numbers we cite. Numbers move between surveys: rejected mail ballots were C4a
 * in 2020 and are C9a in 2024. Check them against the EAC's codebook for the year before changing this.
 */
export const SURVEY_ITEM_YEAR = 2024;
