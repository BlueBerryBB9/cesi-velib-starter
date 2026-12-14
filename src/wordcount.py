
from collections import defaultdict

# Données d'entrée
lignes = [
    "data spark data",
    "flink spark data"
]

# ÉTAPE 1 : MAP
# Transformer chaque mot en paire (mot, 1)
paires = [(mot, 1) for l in lignes for mot in l.split()]

print("=== MAP ===")
print(paires)

# ÉTAPE 2 : SHUFFLE
# Regrouper les valeurs par mot
groupes = defaultdict(list)

for mot, n in paires:
    groupes[mot].append(n)

print("\n=== SHUFFLE ===")
print(dict(groupes))

# ÉTAPE 3 : REDUCE
# Additionner les occurrences de chaque mot
resultat = {
    mot: sum(valeurs)
    for mot, valeurs in groupes.items()
}

print("\n=== REDUCE ===")
print(resultat)
