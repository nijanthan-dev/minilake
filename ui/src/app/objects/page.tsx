import { RecordBrowser } from "@/components/records/record-browser";
import { CATALOG_OBJECTS } from "@/lib/record-kinds";

export default function CatalogObjectsPage() {
  return <RecordBrowser title="Catalog objects" kinds={CATALOG_OBJECTS} />;
}
