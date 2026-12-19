import { RecordBrowser } from "@/components/records/record-browser";
import { ALERTS } from "@/lib/record-kinds";

export default function AlertsPage() {
  return <RecordBrowser title="Alerts" kinds={ALERTS} />;
}
