import { RecordBrowser } from "@/components/records/record-browser";
import { ACCESS } from "@/lib/record-kinds";

export default function AccessPage() {
  return <RecordBrowser title="Access" kinds={ACCESS} />;
}
