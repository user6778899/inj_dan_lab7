import unittest

from decision_model import classify
from prepare_batch import prepare_batch


class DecisionTests(unittest.TestCase):
    def test_grade_and_work_format_synonyms(self):
        self.assertEqual(classify("Senior Python developer, удалённая работа"), ("senior", "удалённо"))
        self.assertEqual(classify("Джуниор-разработчик, гибридный график"), ("junior", "гибрид"))
        self.assertEqual(classify("Инженер, работа в офисе"), ("unknown", "офис"))

    def test_unknown_when_keywords_are_missing(self):
        self.assertEqual(classify("Python-разработчик, условия не указаны"), ("unknown", "не указано"))

    def test_title_grade_takes_precedence_over_requirement_text(self):
        self.assertEqual(
            classify("Junior Python Developer", "Опыт Senior-разработчика будет плюсом"),
            ("junior", "не указано"),
        )

    def test_selection_sorts_and_deduplicates_descriptions(self):
        from datetime import datetime

        rows = [
            {"vacancy_id": "10", "name": "Python A", "description": "same",
             "published_at": datetime(2024, 1, 1)},
            {"vacancy_id": "12", "name": "Python B", "description": "new",
             "published_at": datetime(2024, 1, 2)},
            {"vacancy_id": "11", "name": "Python C", "description": "same",
             "published_at": datetime(2024, 1, 1)},
        ]
        selected, eligible, duplicates = prepare_batch(rows, limit=3)
        self.assertEqual([row["vacancy_id"] for row in selected], [12, 11])
        self.assertEqual((eligible, duplicates), (3, 1))


if __name__ == "__main__":
    unittest.main()
