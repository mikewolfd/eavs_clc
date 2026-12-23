/**
 * The six big questions, in the reader's words. Shared by the server and the client so that a
 * question has one name everywhere. Nothing here depends on the data: numbers, years and counts
 * are added by the server from the live tables.
 */
export interface QuestionMeta {
  slug: string;
  /** Heading, always the reader's own question. */
  title: string;
  /** Short topic label for filters and breadcrumbs. */
  topic: string;
  shortDesc: string;
  whyItMatters: string[];
}

export const QUESTIONS: QuestionMeta[] = [
  {
    slug: 'mail',
    title: 'Did mail ballots count?',
    topic: 'Mail ballots',
    shortDesc: 'How many were rejected, why, and whether voters could fix a problem in time.',
    whyItMatters: [
      'A rejected mail ballot is a vote that was cast and not counted. Rejection rates depend on state rules, how strictly signatures are checked, postal timing, and whether voters are told in time to fix a problem.',
      "Use this page to see where rates are unusual for places like them, and which explanations the data can and can't rule out.",
    ],
  },
  {
    slug: 'removals',
    title: 'Who gets taken off the voter list?',
    topic: 'Voter lists',
    shortDesc: 'Removals, mailed address checks, and the rules behind them.',
    whyItMatters: [
      'Election offices take people off the list when they die, move away, or stop being eligible. That is routine work, and a list that is never cleaned gets out of date.',
      'If someone is taken off by mistake, they may only find out when they try to vote. This page shows removals next to how many we would expect from people moving or dying.',
    ],
  },
  {
    slug: 'provisional',
    title: 'Did provisional ballots count?',
    topic: 'Provisional ballots',
    shortDesc: "The ballot you get when your name or eligibility can't be confirmed at the polls.",
    whyItMatters: [
      "A provisional ballot is a backup. Officials check it after Election Day and count it if the voter turns out to be eligible.",
      'When many are rejected, it can point to out-of-date voter lists, voters sent to the wrong polling place, or ID rules people did not expect.',
    ],
  },
  {
    slug: 'uocava',
    title: 'Could military and overseas voters vote?',
    topic: 'Military and overseas',
    shortDesc: 'Ballots sent abroad, sent back, and rejected for arriving late.',
    whyItMatters: [
      'Service members and citizens abroad vote by mail over long distances. A ballot that leaves late or travels slowly may miss the deadline.',
      'Federal law gives these voters extra protections. This page shows how many of their ballots came back and how many were counted.',
    ],
  },
  {
    slug: 'equipment',
    title: 'Were there enough poll workers and machines?',
    topic: 'Poll workers and machines',
    shortDesc: 'Staffing, voting machines without paper records, and wait times.',
    whyItMatters: [
      'Polling places need people to run them and machines that work. When either runs short, lines can get longer and mistakes harder to catch.',
      'A paper record lets officials check the machine count by hand afterward. That check is called an audit.',
    ],
  },
  {
    slug: 'missing',
    title: 'What did election offices leave out?',
    topic: 'Missing data',
    shortDesc: 'Which places leave questions blank, and what that can hide.',
    whyItMatters: [
      "Every other page on this site depends on election offices answering the federal survey. A blank answer means we can't tell what happened there.",
      'A low reporting score does not mean an election was run badly. It means less of the record can be checked.',
    ],
  },
];

export const QUESTION_BY_SLUG: Record<string, QuestionMeta> = Object.fromEntries(
  QUESTIONS.map((q) => [q.slug, q]),
);
