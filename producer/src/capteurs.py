"""Simulation des capteurs : température (°C), humidité (%) et vibration (Hz).

Chaque couple (capteur, type) a un niveau de base fixe, une variation lente (cycle d'une heure),
une oscillation rapide de période 10 s (cycle de la machine surveillée) et un petit bruit uniforme.

Pourquoi ce réglage : la règle du sujet lève une alerte au-delà de 2 écarts-types. Avec un bruit
gaussien, environ 4,6 % des valeurs normales dépasseraient ce seuil par hasard, et même avec un
bruit uniforme on a mesuré une fausse alerte par minute et par couple (l'écart-type calculé sur
60 valeurs varie trop). Une oscillation de 10 s tient exactement 3 fois dans une fenêtre de 30 s
alignée sur la grille de 10 s : sa moyenne et son écart-type sur la fenêtre sont stables, et une
valeur normale ne s'écarte jamais de plus d'environ 1,7 écart-type. Seuls les pics injectés
dépassent 2. Les tests (tests/test_anomalies.py) vérifient les deux sens.
"""

import math
import random

TYPES = ("temperature", "humidite", "vibration")
NB_CAPTEURS = 10
PERIODE_LENTE_S = 3600
PERIODE_RAPIDE_S = 10

# base : plage où l'on tire le niveau de chaque capteur ; oscillation : amplitude du cycle de 10 s ;
# bruit : demi-largeur du bruit uniforme ; lent : amplitude du cycle d'une heure ; pic : écart d'une anomalie
REGLAGES = {
    "temperature": {"base": (18.0, 26.0), "oscillation": 0.6, "bruit": 0.12, "lent": 0.5, "pic": 6.0,
                    "bornes": (-40.0, 85.0)},
    "humidite": {"base": (35.0, 65.0), "oscillation": 1.5, "bruit": 0.3, "lent": 1.0, "pic": 15.0,
                 "bornes": (0.0, 100.0)},
    "vibration": {"base": (40.0, 60.0), "oscillation": 2.5, "bruit": 0.5, "lent": 1.0, "pic": 25.0,
                  "bornes": (0.0, 1000.0)},
}


def identifiants():
    return [f"capteur-{i}" for i in range(1, NB_CAPTEURS + 1)]


class Simulateur:
    def __init__(self, graine=42):
        # la graine fixe les niveaux de base : le script d'injection retrouve les mêmes valeurs normales
        tirage = random.Random(graine)
        self.base = {}
        self.phase = {}
        for capteur in identifiants():
            for type_mesure in TYPES:
                bas, haut = REGLAGES[type_mesure]["base"]
                self.base[(capteur, type_mesure)] = tirage.uniform(bas, haut)
                self.phase[(capteur, type_mesure)] = tirage.uniform(0, 2 * math.pi)
        self.bruit = random.Random()

    def niveau(self, capteur, type_mesure, t_s):
        """Valeur attendue sans bruit à l'instant t_s (secondes)."""
        r = REGLAGES[type_mesure]
        base = self.base.get((capteur, type_mesure), sum(r["base"]) / 2)
        phase = self.phase.get((capteur, type_mesure), 0.0)
        return (base + r["lent"] * math.sin(2 * math.pi * t_s / PERIODE_LENTE_S + phase)
                + r["oscillation"] * math.sin(2 * math.pi * t_s / PERIODE_RAPIDE_S + phase))

    def valeur(self, capteur, type_mesure, t_s, anomalie=False):
        r = REGLAGES[type_mesure]
        v = self.niveau(capteur, type_mesure, t_s) + self.bruit.uniform(-r["bruit"], r["bruit"])
        if anomalie:
            v += self.bruit.choice((-1, 1)) * r["pic"]
        bas, haut = r["bornes"]
        return round(min(max(v, bas), haut), 3)
