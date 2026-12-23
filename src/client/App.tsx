import React, { useEffect } from 'react';
import { BrowserRouter, Navigate, Route, Routes, useLocation, useParams } from 'react-router-dom';
import { SiteLayout } from './components/Layout';
import { WorkingNotice } from './components/WorkingNotice';
import { HomePage } from './pages/HomePage';
import { FindingsIndexPage } from './pages/FindingsIndexPage';
import { FindingDetailPage } from './pages/FindingDetailPage';
import { TopicsIndexPage } from './pages/TopicsIndexPage';
import { TopicPage } from './pages/TopicPage';
import { ComparePage } from './pages/ComparePage';
import { DataLibraryPage } from './pages/DataLibraryPage';
import { DataTablePage } from './pages/DataTablePage';
import { DistrictPage } from './pages/DistrictPage';
import { PlacesIndexPage } from './pages/PlacesIndexPage';
import { StatePage } from './pages/StatePage';
import { TownPage } from './pages/TownPage';
import { CountyPage } from './pages/CountyPage';
import { ExplorePage } from './pages/ExplorePage';
import { ZipPage } from './pages/ZipPage';
import { WaitTimesPage } from './pages/WaitTimesPage';
import { MethodPage } from './pages/MethodPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SearchPage } from './pages/SearchPage';
import { TOPICS } from '../server/topics';

/** Goes to the top of a new page, or to the section a #link names once the page has loaded it. */
function ScrollToTarget() {
  const { pathname, hash } = useLocation();
  useEffect(() => {
    if (!hash) {
      window.scrollTo(0, 0);
      return;
    }
    const id = decodeURIComponent(hash.slice(1));
    const jump = () => {
      const el = document.getElementById(id);
      el?.scrollIntoView();
      return el !== null;
    };
    if (jump()) return;
    const observer = new MutationObserver(() => {
      if (jump()) observer.disconnect();
    });
    observer.observe(document.body, { childList: true, subtree: true });
    const timer = window.setTimeout(() => observer.disconnect(), 15_000);
    return () => {
      observer.disconnect();
      window.clearTimeout(timer);
    };
  }, [pathname, hash]);
  return null;
}

/** The older question addresses still work. Those that lead a topic now go to the topic's page. */
function QuestionAddress() {
  const slug = (useParams().slug ?? '').toLowerCase();
  const topic = TOPICS.find((t) => t.leadQuestion === slug);
  if (topic) return <Navigate to={`/topics/${topic.slug}`} replace />;
  return <TopicPage kind="question" />;
}

export function App() {
  return (
    <BrowserRouter>
      <ScrollToTarget />
      <WorkingNotice />
      <SiteLayout>
        <Routes>
          <Route path="/" element={<HomePage />} />
          <Route path="/findings" element={<FindingsIndexPage />} />
          <Route path="/findings/:id" element={<FindingDetailPage />} />
          <Route path="/topics" element={<TopicsIndexPage />} />
          <Route path="/topics/:slug" element={<TopicPage />} />
          <Route path="/questions" element={<Navigate to="/topics" replace />} />
          <Route path="/questions/:slug" element={<QuestionAddress />} />
          <Route path="/places" element={<PlacesIndexPage />} />
          <Route path="/places/zip" element={<ZipPage />} />
          <Route path="/places/compare" element={<ComparePage />} />
          <Route path="/places/:state/districts/:code" element={<DistrictPage />} />
          <Route path="/places/:state/towns/:id" element={<TownPage />} />
          <Route path="/places/:state" element={<StatePage />} />
          <Route path="/places/:state/:fips" element={<CountyPage />} />
          <Route path="/data" element={<DataLibraryPage />} />
          <Route path="/data/:alias" element={<DataTablePage />} />
          <Route path="/explore" element={<ExplorePage />} />
          <Route path="/wait-times" element={<WaitTimesPage />} />
          <Route path="/how-we-know" element={<MethodPage />} />
          <Route path="/search" element={<SearchPage />} />
          <Route path="*" element={<NotFoundPage />} />
        </Routes>
      </SiteLayout>
    </BrowserRouter>
  );
}
