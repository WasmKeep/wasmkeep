import { defineFront } from "@wasmkeep/sdk/front";
import * as s3 from "@wasmkeep/sdk/s3";

export default defineFront({
  fetch() {
    return s3.linkDownload("photos", "cover.jpg");
  },
});
