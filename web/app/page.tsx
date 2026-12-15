import Dashboard from "@/components/Dashboard";
import Pipeline from "@/components/Pipeline";
import { site } from "@/lib/site";

const AI_RULES = [
  {
    title: "Hints before solutions",
    text: "When I get stuck, the tutor gives a hint, then a bigger hint. I see a solution only if I ask for it.",
  },
  {
    title: "Checks decide, not opinions",
    text: "Every exercise starts with failing checks. I tick it off only when they pass.",
  },
  {
    title: "I write the pipeline code",
    text: "AI reviews my work and points out mistakes. I write and debug the Spark and SQL myself.",
  },
];

const BACKGROUND = [
  {
    title: "Software development",
    text: "A bachelor's degree in Software Development. I bring version control, testing and code review habits to data work.",
  },
  {
    title: "Construction superintendent",
    text: "Sequencing trades, inspections and deadlines. A pipeline has the same shape: dependencies, quality gates and a schedule to keep.",
  },
  {
    title: "Client success",
    text: "Turning what a customer says into what they need, and owning a problem until it is solved.",
  },
];

export default function Home() {
  const links = Object.entries(site.links).filter(([, href]) => href);

  return (
    <>
      <header className="topbar wrap">
        <a className="brand" href="#top">
          {site.name}
        </a>
        <nav aria-label="Sections">
          <a href="#pipeline">Pipeline</a>
          <a href="#dashboard">Dashboard</a>
          <a href="#learning">Learning</a>
          <a href="#about">About</a>
        </nav>
      </header>

      <main id="top">
        <section className="hero wrap">
          <p className="role">{site.role}</p>
          <h1>I&rsquo;m building a fuel retailer&rsquo;s data pipeline, from raw files to gold tables.</h1>
          <p className="lede">
            Fifty simulated stores send messy sales files. I use Databricks and PySpark to turn them
            into tables a business can trust. The dashboard below shows what those tables are for.
          </p>
          <p className="actions">
            <a className="button" href="#dashboard">
              See the dashboard
            </a>
            {links.map(([label, href]) => (
              <a key={label} className="button quiet" href={href}>
                {label}
              </a>
            ))}
          </p>
        </section>

        <Pipeline />

        <section id="dashboard" className="band">
          <div className="wrap">
            <h2>Sales and weather, by region</h2>
            <p className="intro">
              Daily sales joined to the weather: the starting point for forecasting demand.
            </p>
            <Dashboard />
          </div>
        </section>

        <section id="learning" className="wrap section">
          <h2>How I use AI to learn</h2>
          <p className="intro">
            I set up an AI tutor with rules, so that it teaches me instead of doing the work for me.
          </p>
          <ul className="columns">
            {AI_RULES.map((rule) => (
              <li key={rule.title}>
                <h3>{rule.title}</h3>
                <p>{rule.text}</p>
              </li>
            ))}
          </ul>
          <p className="note">
            This website is the exception: Claude Code built its layout and charts, so I could spend my
            time on the data.
          </p>
        </section>

        <section id="about" className="wrap section">
          <h2>About me</h2>
          <p className="intro">
            I&rsquo;m a new graduate who worked with clients and ran construction sites before writing
            software.
          </p>
          <ul className="columns">
            {BACKGROUND.map((item) => (
              <li key={item.title}>
                <h3>{item.title}</h3>
                <p>{item.text}</p>
              </li>
            ))}
          </ul>
        </section>
      </main>

      <footer className="wrap">
        <p>{site.name}. All store, sales and weather data on this site is synthetic.</p>
      </footer>
    </>
  );
}
