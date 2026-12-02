// Index de la base iot, créés par l'image mongo au premier démarrage (volume mongo-data vide).
// Le job Spark recrée les mêmes index au démarrage (create_index ne fait rien s'ils existent déjà),
// donc une base existante sans ce script reste correcte.
const iot = db.getSiblingDB("iot");

// clé métier d'un agrégat : un seul document par (capteur, type, début de fenêtre)
iot.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: 1 },
  { unique: true, name: "cle_metier_unique" }
);
// lecture de l'API : les fenêtres d'un capteur et d'un type, des plus récentes aux plus anciennes
iot.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: -1 },
  { name: "capteur_type_fenetre_desc" }
);

iot.mesures.createIndex({ capteur_id: 1, type: 1, event_time: -1 }, { name: "capteur_type_temps" });
iot.mesures.createIndex({ event_time: 1 }, { name: "temps" });

iot.alertes.createIndex({ statut: 1, event_time: -1 }, { name: "statut_temps" });
iot.alertes.createIndex({ capteur_id: 1, type: 1, event_time: -1 }, { name: "capteur_type_temps" });

iot.dlq.createIndex({ arrivee_kafka: 1 }, { name: "arrivee" });

iot.consolidations_quotidiennes.createIndex(
  { date: 1, capteur_id: 1, type: 1 },
  { unique: true, name: "cle_jour" }
);
