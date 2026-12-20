import { RecordBrowser } from "@/components/records/record-browser";
import { PROJECTS } from "@/lib/record-kinds";

export default function ProjectsPage() {
  return <RecordBrowser title="Pipelines and ML" kinds={PROJECTS} />;
}
