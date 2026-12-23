// Search over a small index: names of places, findings, topics, measures and tables.
// The index is one small file, so the static site can search without the full data.

import { expandSearchQuery } from './analytics.js';
import { MEASURE_SPECS } from './core-store.js';
import { questionPath, topicOfQuestion } from './topics.js';
import type { FindingCardSummary, QuestionOverview, SearchResponse } from './types.js';

export interface SearchIndex {
  yearSpan: string;
  states: Array<{ name: string; abbr: string }>;
  counties: Array<{ name: string; stateAbbr: string; fips: string }>;
  vcus?: Array<{
    name: string;
    base: string;
    stateAbbr: string;
    geoId: string;
    grain: string | null;
    parentCounty: string | null;
    isMultiCounty: boolean;
    voters: number | null;
  }>;
  findings: Array<{ card: FindingCardSummary; text: string }>;
  questions: QuestionOverview[];
  datasets: Array<{ alias: string; name: string; layer: string; rows: number; description: string }>;
}

export function searchIndex(index: SearchIndex, rawQuery: string): SearchResponse {
  const query = rawQuery.trim();
  const { tokens, jargon } = expandSearchQuery(query);
  const qLower = query.toLowerCase();

  if (!query) {
    return {
      query: '',
      jargonNote: null,
      bestMatch: null,
      groups: {
        places: index.states
          .slice(0, 8)
          .map((s) => ({
            title: s.name,
            subtitle: `State overview · ${s.abbr}`,
            to: `/places/${s.abbr.toLowerCase()}`,
            badge: 'State',
          })),
        findings: index.findings.slice(0, 4).map((f) => f.card),
        questions: index.questions,
        measures: Object.values(MEASURE_SPECS).slice(0, 6).map((m) => ({
          key: m.key,
          title: m.label,
          subtitle: m.description,
          to: `/explore?measure=${m.key}`,
          officialCode: m.eavsItems,
        })),
        datasets: [],
      },
      totalCount: 0,
    };
  }

  const matchesText = (haystack: string): boolean => {
    const h = haystack.toLowerCase();
    if (h.includes(qLower)) return true;
    return tokens.length > 0 && tokens.every((t) => h.includes(t));
  };

  // Places: states, counties, and latest-year VCUs (towns, cities, election boards)
  const stateMatches = index.states
    .filter((s) => (s.abbr.toLowerCase() === qLower || matchesText(`${s.name} ${s.abbr}`)))
    .map((s) => ({
      title: s.name,
      subtitle: `State overview · ${s.abbr}`,
      to: `/places/${s.abbr.toLowerCase()}`,
      badge: 'State',
      exact: s.abbr.toLowerCase() === qLower || s.name.toLowerCase() === qLower,
    }));

  const countyMatches = index.counties
    .filter((c) => matchesText(`${c.name} ${c.stateAbbr} ${c.fips}`))
    .slice(0, 12)
    .map((c) => ({
      title: `${c.name}, ${c.stateAbbr}`,
      subtitle: `County profile · FIPS ${c.fips}`,
      to: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
      badge: 'County',
      exact: c.name.toLowerCase() === qLower,
    }));

  const vcuMatches = (index.vcus ?? [])
    .filter((v) => matchesText(`${v.name} ${v.base} ${v.stateAbbr} ${v.geoId}`))
    .map((v) => {
      const exact =
        v.name.toLowerCase() === qLower ||
        v.base === qLower ||
        `${v.base}, ${v.stateAbbr.toLowerCase()}` === qLower ||
        `${v.base} ${v.stateAbbr.toLowerCase()}` === qLower;
      const grainLabel = v.grain
        ? v.grain.replace(/_/g, ' ').replace(/^\w/, (ch) => ch.toUpperCase())
        : 'Municipality';
      const detailParts = [
        `${grainLabel} election office`,
        v.isMultiCounty ? 'Multi-county municipality' : v.parentCounty,
        v.voters !== null ? `${v.voters.toLocaleString('en-US')} registered voters` : null,
      ].filter(Boolean);
      return {
        title: `${v.name}, ${v.stateAbbr}`,
        subtitle: detailParts.join(' · '),
        to: `/explore?level=town&state=${encodeURIComponent(v.stateAbbr)}&q=${encodeURIComponent(v.name)}`,
        badge: `City or town · ${v.stateAbbr}`,
        exact,
        voters: v.voters ?? -1,
      };
    })
    .sort((a, b) => Number(b.exact) - Number(a.exact) || b.voters - a.voters || a.title.localeCompare(b.title))
    .slice(0, 12);

  const seenPlaceUrls = new Set<string>();
  const combinedPlaces: Array<{ title: string; subtitle: string; to: string; badge: string }> = [];
  const pushPlace = (p: { title: string; subtitle: string; to: string; badge: string }) => {
    if (seenPlaceUrls.has(p.to)) return;
    seenPlaceUrls.add(p.to);
    combinedPlaces.push({ title: p.title, subtitle: p.subtitle, to: p.to, badge: p.badge });
  };
  for (const s of stateMatches.filter((x) => x.exact)) pushPlace(s);
  for (const c of countyMatches.filter((x) => x.exact)) pushPlace(c);
  for (const v of vcuMatches.filter((x) => x.exact)) pushPlace(v);
  for (const s of stateMatches) pushPlace(s);
  for (const c of countyMatches.slice(0, 8)) pushPlace(c);
  for (const v of vcuMatches.slice(0, 8)) pushPlace(v);
  const places = combinedPlaces.slice(0, 18);

  const findings = index.findings
    .filter((f) => matchesText(f.text) || (jargon && f.card.questionSlug === jargon.questionSlug))
    .map((f) => f.card);

  const questions = index.questions.filter(
    (q) => matchesText(`${q.title} ${q.shortDesc} ${q.sourceLabel}`) || (jargon && q.slug === jargon.questionSlug),
  );

  const measures = Object.values(MEASURE_SPECS)
    .filter(
      (m) =>
        matchesText(`${m.label} ${m.description} ${m.eavsItems} ${m.formula}`) ||
        (jargon && m.topicSlug === topicOfQuestion(jargon.questionSlug).slug),
    )
    .map((m) => ({
      key: m.key,
      title: m.label,
      subtitle: m.description,
      to: `/explore?measure=${m.key}`,
      officialCode: m.eavsItems,
    }));

  const datasets = index.datasets
    .filter((d) => matchesText(`${d.alias} ${d.name} ${d.description}`))
    .slice(0, 10)
    .map((d) => ({
      alias: d.alias,
      title: d.name,
      layer: d.layer,
      rows: d.rows,
      description: d.description.slice(0, 180),
    }));

  // Choose Best Match: exact state -> exact county -> exact VCU -> election jargon/acronym -> partial county -> partial VCU -> finding -> place -> measure
  const jargonQuestion = jargon ? questions.find((q) => q.slug === jargon.questionSlug) : undefined;
  let bestMatch: SearchResponse['bestMatch'] = null;
  if (stateMatches[0]?.exact) {
    bestMatch = {
      kind: 'State overview',
      title: stateMatches[0].title,
      subtitle: `See ${index.yearSpan} election records, county comparisons, and rules for ${stateMatches[0].title}.`,
      to: stateMatches[0].to,
      badge: 'State',
    };
  } else if (countyMatches[0]?.exact) {
    bestMatch = {
      kind: 'County profile',
      title: countyMatches[0].title,
      subtitle: `Compare ${countyMatches[0].title} against similar counties across mail ballots, removals, and wait times.`,
      to: countyMatches[0].to,
      badge: 'County',
    };
  } else if (vcuMatches[0]?.exact) {
    bestMatch = {
      kind: 'City or town election office',
      title: vcuMatches[0].title,
      subtitle: vcuMatches[0].subtitle,
      to: vcuMatches[0].to,
      badge: vcuMatches[0].badge,
    };
  } else if (jargonQuestion) {
    bestMatch = {
      kind: 'Big question',
      title: jargonQuestion.title,
      subtitle: jargonQuestion.shortDesc,
      to: questionPath(jargonQuestion.slug),
      badge: 'Question',
    };
  } else if (countyMatches[0]) {
    bestMatch = {
      kind: 'County profile',
      title: countyMatches[0].title,
      subtitle: `Compare ${countyMatches[0].title} against similar counties across mail ballots, removals, and wait times.`,
      to: countyMatches[0].to,
      badge: 'County',
    };
  } else if (vcuMatches[0]) {
    bestMatch = {
      kind: 'City or town election office',
      title: vcuMatches[0].title,
      subtitle: vcuMatches[0].subtitle,
      to: vcuMatches[0].to,
      badge: vcuMatches[0].badge,
    };
  } else if (findings[0]) {
    bestMatch = {
      kind: findings[0].kindLabel,
      title: findings[0].title,
      subtitle: findings[0].plainSentence,
      to: `/findings/${findings[0].id}`,
      badge: `${findings[0].checksAgree} of ${findings[0].checksTotal} checks agree`,
    };
  } else if (places[0]) {
    bestMatch = {
      kind: places[0].badge,
      title: places[0].title,
      subtitle: places[0].subtitle,
      to: places[0].to,
      badge: places[0].badge,
    };
  } else if (measures[0]) {
    bestMatch = {
      kind: 'Measure',
      title: measures[0].title,
      subtitle: measures[0].subtitle,
      to: measures[0].to,
      badge: measures[0].officialCode,
    };
  }

  return {
    query,
    jargonNote: jargon?.note ?? null,
    bestMatch,
    groups: { places, findings, questions, measures, datasets },
    totalCount: places.length + findings.length + questions.length + measures.length + datasets.length,
  };
}
