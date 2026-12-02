"""Tests sans Docker : règles d'anomalies et réglage du simulateur.

    python -m unittest discover -s tests -v
"""

import os
import statistics
import sys
import unittest

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RACINE, "spark", "jobs"))
sys.path.insert(0, os.path.join(RACINE, "producer", "src"))

import anomalies  # noqa: E402
from capteurs import TYPES, Simulateur, identifiants  # noqa: E402


class TestFenetreReference(unittest.TestCase):
    def test_exemple_du_docstring(self):
        # 12:00:47 -> référence [12:00:10, 12:00:40)
        t = 47_000
        self.assertEqual(anomalies.fenetre_reference(t), (10_000, 40_000))

    def test_la_valeur_n_est_jamais_dans_sa_reference(self):
        for t in range(0, 200_000, 137):
            debut, fin = anomalies.fenetre_reference(t)
            self.assertTrue(debut < fin <= t)
            self.assertEqual(fin - debut, 30_000)


class TestRegle(unittest.TestCase):
    def test_moins_de_5_observations(self):
        self.assertFalse(anomalies.est_anomalie(100, 10, 1, 4))

    def test_ecart_type_nul(self):
        self.assertFalse(anomalies.est_anomalie(100, 10, 0.0, 60))

    def test_seuil_strict(self):
        self.assertFalse(anomalies.est_anomalie(12, 10, 1, 60))  # exactement 2 sigma : pas d'alerte
        self.assertTrue(anomalies.est_anomalie(12.01, 10, 1, 60))
        self.assertTrue(anomalies.est_anomalie(7.9, 10, 1, 60))


def simuler(simulateur, capteur, type_mesure, duree_s, pics=()):
    """Valeurs toutes les 500 ms, comme le producteur. pics : instants (ms) où injecter une anomalie."""
    valeurs = []
    for t in range(0, duree_s * 1000, 500):
        valeurs.append((t, simulateur.valeur(capteur, type_mesure, t / 1000, anomalie=t in pics)))
    return valeurs


def alertes(valeurs):
    """Applique la règle à chaque valeur, avec sa fenêtre de référence calculée sur les valeurs."""
    trouvees = []
    for t, v in valeurs:
        debut, fin = anomalies.fenetre_reference(t)
        ref = [x for (s, x) in valeurs if debut <= s < fin]
        if len(ref) < 2:
            continue
        if anomalies.est_anomalie(v, statistics.mean(ref), statistics.stdev(ref), len(ref)):
            trouvees.append(t)
    return trouvees


class TestSimulateur(unittest.TestCase):
    def test_pas_de_fausse_alerte_sur_10_minutes(self):
        sim = Simulateur(42)
        for capteur in identifiants()[:3]:
            for type_mesure in TYPES:
                with self.subTest(capteur=capteur, type=type_mesure):
                    self.assertEqual(alertes(simuler(sim, capteur, type_mesure, 600)), [])

    def test_chaque_pic_est_detecte(self):
        sim = Simulateur(42)
        pics = {60_000, 160_000, 300_000}
        for type_mesure in TYPES:
            with self.subTest(type=type_mesure):
                trouvees = alertes(simuler(sim, "capteur-1", type_mesure, 400, pics))
                self.assertEqual(set(trouvees), pics)

    def test_valeurs_dans_les_bornes_physiques(self):
        sim = Simulateur(42)
        for t in range(0, 3_600_000, 10_000):
            self.assertTrue(0 <= sim.valeur("capteur-2", "humidite", t / 1000, anomalie=True) <= 100)

    def test_meme_graine_meme_niveau(self):
        self.assertEqual(Simulateur(42).niveau("capteur-3", "temperature", 100),
                         Simulateur(42).niveau("capteur-3", "temperature", 100))


if __name__ == "__main__":
    unittest.main()
