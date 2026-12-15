// Row counts are from the first load in databricks/day04_medallion_autoloader.py (January and February).
const STAGES = [
  {
    key: "raw",
    name: "Raw files",
    figure: "2 files",
    rule: "Monthly sales files land in a folder, just as the stores sent them.",
    detail: "CSV in a Databricks volume",
  },
  {
    key: "bronze",
    name: "Bronze",
    figure: "101,000 rows",
    rule: "Keep every row, including the broken ones, and record which file it came from.",
    detail: "Auto Loader, append only",
  },
  {
    key: "silver",
    name: "Silver",
    figure: "99,534 rows",
    rule: "Remove duplicates and unreadable dates. Loading a file twice changes nothing.",
    detail: "Streaming MERGE on transaction ID",
  },
  {
    key: "gold",
    name: "Gold",
    figure: "In progress",
    rule: "Answer one question per table, such as how sales move with the weather.",
    detail: "Daily sales by store and by region",
  },
];

export default function Pipeline() {
  return (
    <section id="pipeline" className="wrap section">
      <h2>The pipeline</h2>
      <p className="intro">
        Each layer has one job. The counts are from the first load: January and February sales.
      </p>
      <ol className="pipeline">
        {STAGES.map((stage) => (
          <li key={stage.key} className={`stage ${stage.key}`}>
            <h3>{stage.name}</h3>
            <p className="figure">{stage.figure}</p>
            <p>{stage.rule}</p>
            <p className="detail">{stage.detail}</p>
          </li>
        ))}
      </ol>
    </section>
  );
}
