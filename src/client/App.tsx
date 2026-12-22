import React, { useEffect } from 'react';
import { BrowserRouter, Route, Routes, useLocation } from 'react-router-dom';
import { SiteLayout } from './components/Layout';
import { HomePage } from './pages/HomePage';
import { FindingsIndexPage } from './pages/FindingsIndexPage';
import { FindingDetailPage } from './pages/FindingDetailPage';
import { QuestionsIndexPage } from './pages/QuestionsIndexPage';
import { QuestionDetailPage } from './pages/QuestionDetailPage';
import { PlacesIndexPage } from './pages/PlacesIndexPage';
import { StatePage } from './pages/StatePage';
import { CountyPage } from './pages/CountyPage';
import { ExplorePage } from './pages/ExplorePage';
import { WaitTimesPage } from './pages/WaitTimesPage';
import { MethodPage } from './pages/MethodPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SearchPage } from './pages/SearchPage';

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

export function App() {
  return (
    <BrowserRouter>
      <ScrollToTarget />
      <SiteLayout>
        <Routes>
          <Route path="/" element={<HomePage />} />
          <Route path="/findings" element={<FindingsIndexPage />} />
          <Route path="/findings/:id" element={<FindingDetailPage />} />
          <Route path="/questions" element={<QuestionsIndexPage />} />
          <Route path="/questions/:slug" element={<QuestionDetailPage />} />
          <Route path="/places" element={<PlacesIndexPage />} />
          <Route path="/places/:state" element={<StatePage />} />
          <Route path="/places/:state/:fips" element={<CountyPage />} />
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
