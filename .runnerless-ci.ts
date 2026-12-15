import {
  badge, BadgeSize, BadgeSource, checks, Delivery, jobs, operation,
  packages, RegistryPublishRequest, release, repo, workflow,
} from "runnerless/v1";

const program = workflow()
  .titlePolicy()
  .use(badge("badge", BadgeSize.Medium, BadgeSource.SlowestJob))
  .use(release.please())
  .codexReview()
  .on("crate-publishing", ["workflow_run", "runnerless_completion"], publishCrates);

export function configure(): void { program.configure(); }
export function run(): void { program.run(); }

function publishCrates(d: Delivery): void {
  if (d.isCompletion()) {
    const job = jobs.find("publish-micro-h2");
    if (job.found) checks.report("crates-micro-h2", job.succeeded(), "crates.io publication: " + job.describe());
    return;
  }
  if (!d.workflowRunSucceeded(".github/workflows/publish-release.yml")) return;
  const version = repo.readText("version.txt", "head").trim();
  const tag = "v" + version;
  if (!packages.releasePublished(tag, version)) return;
  packages.crates(
    operation("publish-micro-h2"),
    new RegistryPublishRequest(tag, version).add("micro-h2", "micro-h2-" + version + ".cargo-upload"),
  );
}
