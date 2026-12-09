import json

from ..mapper import Record, Vernacular


class InternetArchiveRecord(Record):
    def to_UCLDC(self):
        # All collections w/ rikolti_mapper_type__startswith="internet_archive."
        # have first enrichment: Counter({'/select-id?prop=identifier': 2})
        id_handle = self.source_metadata["identifier"].strip().replace(" ", "__")
        self.legacy_couch_db_id = f"{self.collection_id}--{id_handle}"
        return super().to_UCLDC()

    def UCLDC_map(self) -> dict:
        return {
            "calisphere-id": self.source_metadata.get("identifier"),
            "isShownAt": self.map_is_shown_at(),
            "isShownBy": self.map_is_shown_by(),
            "date": self.source_metadata.get("date"),
            "description": self.ensure_list(self.source_metadata.get("description")),
            "format": self.source_metadata.get("format"),
            "identifier": self.ensure_list(self.source_metadata.get("identifier")),
            "language": self.source_metadata.get("language"),
            "type": self.source_metadata.get("mediatype"),
            "rights": self.ensure_list(self.source_metadata.get("rights")),
            "publisher": self.ensure_list(self.source_metadata.get("publisher")),
            "subject": self.map_subject(),
            "title": self.ensure_list(self.source_metadata.get("title")),
            "contributor": self.ensure_list(self.source_metadata.get("contributor")),
            "creator": self.ensure_list(self.source_metadata.get("creator"))
        }
    
    def map_is_shown_at(self):
        identifier = self.source_metadata['identifier']

        return f"https://archive.org/details/{identifier}"

    def map_is_shown_by(self):
        identifier = self.source_metadata['identifier']

        return f"https://archive.org/services/img/{identifier}"

    def map_subject(self) -> list:
        subjects = self.source_metadata.get("subject", [])
        if isinstance(subjects, str):
            subjects = [subjects]

        return [{"name": subject} for subject in subjects]

class InternetArchiveVernacular(Vernacular):
    record_cls = InternetArchiveRecord

    def parse(self, api_response):
        page_element = json.loads(api_response)
        records = page_element.get("response", {}).get("docs", [])
        return self.get_records([record for record in records])