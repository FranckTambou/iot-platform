"""Règles de détection d'anomalies (section 3.2 du sujet), sans Spark ni MongoDB pour pouvoir les tester.

Fenêtre de référence d'une valeur : la fenêtre de 30 s, alignée sur la grille des pas de 10 s,
qui se termine au début du pas de 10 s où tombe la valeur. Elle est donc complète (en temps
événementiel) et ne contient jamais la valeur testée.

Exemple : une valeur à 12:00:47 est dans le pas [12:00:40, 12:00:50). Sa référence est la
fenêtre [12:00:10, 12:00:40).
"""

PAS_MS = 10_000
FENETRE_MS = 30_000
MIN_OBSERVATIONS = 5
NB_ECARTS_TYPES = 2
ECART_TYPE_NUL = 1e-12


def fenetre_reference(event_ms):
    """(début, fin) en ms de la fenêtre de référence d'une valeur."""
    fin = (event_ms // PAS_MS) * PAS_MS
    return fin - FENETRE_MS, fin


def est_anomalie(valeur, moyenne, ecart_type, nb_observations):
    """|v - moyenne| > 2 écarts-types, avec les deux exceptions du sujet."""
    if nb_observations is None or nb_observations < MIN_OBSERVATIONS:
        return False  # pas assez d'observations dans la référence
    if ecart_type is None or ecart_type <= ECART_TYPE_NUL:
        return False  # signal constant : pas d'alerte
    return abs(valeur - moyenne) > NB_ECARTS_TYPES * ecart_type


def fenetre_de_resolution(event_ms_max):
    """Dernière fenêtre complète vue pour un couple : si elle ne contient aucune valeur hors seuil,
    les alertes actives plus anciennes que son début passent à « resolue »."""
    return fenetre_reference(event_ms_max)
