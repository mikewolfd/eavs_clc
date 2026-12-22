/**
 * The nine topics, in the reader's words. Shared by the server and the client so that a topic has
 * one name everywhere. Nothing here depends on the data: numbers, years and counts are added by
 * the server from the live tables.
 */
export interface TopicMeta {
  slug: string;
  /** Menu name. */
  name: string;
  /** Heading, always the reader's own question. */
  title: string;
  shortDesc: string;
  /** Who keeps the records, finishing the sentence "From ...". */
  sources: string;
  /** The older question page this topic took over, if any. Its address leads here. */
  leadQuestion: string | null;
  /** Question pages that sit inside this topic and keep their own address. */
  narrower: string[];
  /** Catalog tags whose tables belong to this topic. */
  tableTags: string[];
  /** Tables that belong here although the catalog tags them for another subject. */
  extraTables: string[];
  whyItMatters: string[];
}

/** Set to false to take election results off the site. Nothing else depends on them. */
export const SHOW_ELECTION_RESULTS = true;
/** The one topic that shows election results, as background. */
export const ELECTION_RESULTS_TOPIC = 'votes';

export const TOPICS: TopicMeta[] = [
  {
    slug: 'mail-voting',
    name: 'Mail voting',
    title: 'Did mail ballots count?',
    shortDesc: 'Rejections and why, whether voters could fix a problem, and how long the mail took.',
    sources: 'the federal survey, state ballot files and the Postal Service',
    leadQuestion: 'mail',
    narrower: [],
    tableTags: ['mail-voting-usps'],
    extraTables: [],
    whyItMatters: [],
  },
  {
    slug: 'voter-rolls',
    name: 'Voter rolls',
    title: 'Who gets taken off the voter list?',
    shortDesc: 'Removals, unusual spikes, and states leaving ERIC, a group that shares voter list records.',
    sources: 'the federal survey, ERIC and state rules',
    leadQuestion: 'removals',
    narrower: [],
    tableTags: ['voter-rolls-eric'],
    extraTables: [],
    whyItMatters: [],
  },
  {
    slug: 'polling-places',
    name: 'Polling places and lines',
    title: 'Could people get to a polling place without a long wait?',
    shortDesc: 'How many polling places opened, how many voters each one served, drop boxes and wait times.',
    sources: 'the federal survey, a national voter survey and county feeds',
    leadQuestion: null,
    narrower: [],
    tableTags: ['polling-access-waits'],
    extraTables: [],
    whyItMatters: [
      'When a polling place closes, its voters go somewhere else. The places that stay open serve more people, and lines can grow.',
      'Fewer polling places is not always worse. Some counties moved to vote centers, where any voter in the county can go.',
    ],
  },
  {
    slug: 'machines',
    name: 'Machines and poll workers',
    title: 'Were there enough poll workers, and can the count be checked?',
    shortDesc: 'Voting equipment, machines with no paper record, staffing and audit laws.',
    sources: 'the federal survey, Verified Voting and state laws',
    leadQuestion: 'equipment',
    narrower: [],
    tableTags: ['voting-equipment-audits'],
    extraTables: [],
    whyItMatters: [],
  },
  {
    slug: 'votes',
    name: 'Votes cast and counted',
    title: 'How many people voted, and were their votes counted?',
    shortDesc: 'Turnout, provisional ballots, military and overseas ballots, and ballots with no countable vote.',
    sources: 'the federal survey, the Census and certified results',
    leadQuestion: null,
    narrower: ['provisional', 'uocava'],
    tableTags: ['turnout-benchmarks'],
    extraTables: [],
    whyItMatters: [
      'Most ballots are counted without a problem. The ones that are not tend to come from backup ballots at the polls and from voters far from home.',
      'Turnout shows how many eligible people took part. It does not show why others did not.',
    ],
  },
  {
    slug: 'money',
    name: 'Money',
    title: 'What do elections cost, and who gets paid?',
    shortDesc: 'Election spending per voter, payments to vendors, and private grants.',
    sources: 'county budgets, open checkbooks and grant records',
    leadQuestion: null,
    narrower: [],
    tableTags: ['election-finance-vendors'],
    extraTables: [],
    whyItMatters: [
      'Local governments pay for most of what happens on Election Day: staff, machines, buildings and printing.',
      'No national record of election spending exists. Only some states publish budgets that can be compared, so this page covers part of the country.',
    ],
  },
  {
    slug: 'equal-access',
    name: 'Equal access',
    title: 'Could everyone vote as easily?',
    shortDesc: 'Voters with disabilities, tribal land, language help, and the local context behind them.',
    sources: 'the Census and language-assistance records',
    leadQuestion: null,
    narrower: [],
    tableTags: [],
    extraTables: ['mart-7-equity-disability-tribal-litigation', 'vra-sec203', 'mail-lifecycle-birdie-disparities-k11'],
    whyItMatters: [
      'Two people in the same county can face very different trips to vote. A step, a form in one language or a long drive can stop one of them.',
      'A gap in turnout shows that something differs between groups. It does not show the cause.',
    ],
  },
  {
    slug: 'laws',
    name: 'Laws and courts',
    title: 'Which laws and court cases changed how people vote?',
    shortDesc: 'The rules in force on each election day, lawsuits, and Supreme Court emergency orders.',
    sources: 'state law and court records',
    leadQuestion: null,
    narrower: [],
    tableTags: ['election-laws-litigation'],
    extraTables: [],
    whyItMatters: [
      'States set most voting rules, so two neighbors across a state line can face different ones. Courts can change a rule weeks before a vote.',
      'A change near an odd number is a clue, not a cause.',
    ],
  },
  {
    slug: 'records',
    name: 'How complete the records are',
    title: 'What did election offices leave out?',
    shortDesc: 'A reporting score for every state and county, and where records disagree.',
    sources: 'the federal survey and its policy survey',
    leadQuestion: 'missing',
    narrower: [],
    tableTags: ['data-transparency'],
    extraTables: [],
    whyItMatters: [],
  },
];

export const TOPIC_BY_SLUG: Record<string, TopicMeta> = Object.fromEntries(TOPICS.map((t) => [t.slug, t]));

/** Tables about places rather than a topic: maps, place lists, precincts and districts. */
export const PLACE_TABLES = { slug: 'places', name: 'Maps and place lists' } as const;

export function topicOfQuestion(questionSlug: string): TopicMeta {
  const topic = TOPICS.find((t) => t.leadQuestion === questionSlug || t.narrower.includes(questionSlug));
  if (!topic) throw new Error(`No topic holds the question "${questionSlug}"`);
  return topic;
}

/** Where a question lives now: its topic's page if it leads the topic, or its own page inside it. */
export function questionPath(questionSlug: string): string {
  const topic = topicOfQuestion(questionSlug);
  return topic.leadQuestion === questionSlug ? `/topics/${topic.slug}` : `/questions/${questionSlug}`;
}

/** Which topics a catalog table belongs to. New tables land by their tags. */
export function topicsOfTable(alias: string, tags: string[]): string[] {
  const topics = TOPICS.filter(
    (t) => t.extraTables.includes(alias) || t.tableTags.some((tag) => tags.includes(tag)),
  ).map((t) => t.slug);
  return topics.length > 0 ? topics : [PLACE_TABLES.slug];
}

export type LayerKey = 'answers' | 'linked' | 'source' | 'unlabeled';

/** The catalog's layers in reader words, from ready-made to raw. */
export const LAYER_LABELS: Record<LayerKey, { name: string; plain: string }> = {
  answers: {
    name: 'Ready to use',
    plain: 'One table per topic, by state, county or district, with the sources already combined.',
  },
  linked: {
    name: 'Matched to places',
    plain: 'Each source lined up to the same states, counties and districts, plus scores and estimates.',
  },
  source: {
    name: 'As published',
    plain: 'Each dataset close to how its publisher released it, cleaned up but not combined.',
  },
  unlabeled: { name: 'Not labeled', plain: 'The catalog does not say how this table was made.' },
};
