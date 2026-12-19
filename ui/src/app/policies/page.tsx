import { RecordBrowser } from "@/components/records/record-browser";
import { POLICIES } from "@/lib/record-kinds";

export default function PoliciesPage() {
  return <RecordBrowser title="Policies and pools" kinds={POLICIES} />;
}
