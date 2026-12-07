"""Reference data for the fictional Kestrel Group: entities, group chart of accounts,
and seven local charts mapped to it.

Local charts are simplified but follow the real numbering logic of each standard
(SKR04 classes, PCG 6-digit accounts, OMFP 1802, Spanish PGC, Swiss KMU, Dutch RGS
reference codes, UK Sage-style nominal codes). This file is the single source the
data generator and the dbt seeds are written from, so they can't drift apart.
"""

ENTITIES = [
    # code, name, country, currency, local_chart, source_format
    ("DE01", "Kestrel Holding GmbH", "DE", "EUR", "SKR04", "datev"),
    ("DE02", "Kestrel Deutschland GmbH", "DE", "EUR", "SKR04", "datev"),
    ("AT01", "Kestrel Austria GmbH", "AT", "EUR", "SKR04", "datev"),
    ("FR01", "Kestrel France SAS", "FR", "EUR", "PCG", "debit_credit"),
    ("ES01", "Kestrel Iberia SL", "ES", "EUR", "PGC", "debit_credit"),
    ("RO01", "Kestrel Romania SRL", "RO", "RON", "OMFP", "debit_credit"),
    ("UK01", "Kestrel UK Ltd", "GB", "GBP", "UK_NOMINAL", "signed"),
    ("NL01", "Kestrel Benelux BV", "NL", "EUR", "RGS", "signed"),
    ("CH01", "Kestrel Schweiz AG", "CH", "CHF", "KMU", "signed"),
]

HOLDING = "DE01"

# group account -> (name, pl_line, statement, base monthly EUR for a mid-sized entity)
GROUP_ACCOUNTS = {
    "4000": ("Subscription revenue", "Revenue", "PL", 820_000),
    "4100": ("Transaction revenue", "Revenue", "PL", 410_000),
    "4900": ("Intercompany management fee income", "Intercompany", "PL", 0),
    "5000": ("Hosting & third-party fees", "COGS", "PL", 210_000),
    "5100": ("Payment processing", "COGS", "PL", 65_000),
    "6000": ("Salaries", "Personnel", "PL", 380_000),
    "6100": ("Social security", "Personnel", "PL", 78_000),
    "6500": ("Paid media", "Marketing", "PL", 55_000),
    "6600": ("Events", "Marketing", "PL", 18_000),
    "7000": ("Software licences", "IT & Software", "PL", 42_000),
    "7100": ("Cloud tooling", "IT & Software", "PL", 21_000),
    "7500": ("Rent & facilities", "Facilities", "PL", 36_000),
    "7800": ("Travel", "Travel", "PL", 14_000),
    "7900": ("Legal & audit", "Professional fees", "PL", 22_000),
    "7950": ("Intercompany management fee expense", "Intercompany", "PL", 0),
    "9999": ("Unmapped suspense", "Suspense", "PL", 0),
    "1400": ("Trade receivables", "Current assets", "BS", 0),
    "1800": ("Cash at bank", "Current assets", "BS", 0),
    "3300": ("Trade payables", "Current liabilities", "BS", 0),
}

ENTITY_SCALE = {
    "DE01": 0.25, "DE02": 1.6, "AT01": 0.45, "FR01": 1.1, "ES01": 0.5,
    "RO01": 0.35, "UK01": 0.9, "NL01": 0.6, "CH01": 0.4,
}

# local chart -> {group_account: [(local_account, local_name), ...]}
# Where two local accounts map to one group account, the generator splits the amount.
CHARTS = {
    "SKR04": {
        "4000": [("4400", "Erlöse 19 % USt Abonnements")],
        "4100": [("4410", "Erlöse 19 % USt Transaktionen")],
        "4900": [("4490", "Erlöse Konzernumlage verbundene Unternehmen")],
        "5000": [("5900", "Fremdleistungen Hosting")],
        "5100": [("5910", "Fremdleistungen Zahlungsabwicklung")],
        "6000": [("6020", "Gehälter")],
        "6100": [("6110", "Gesetzliche soziale Aufwendungen")],
        "6500": [("6600", "Werbekosten")],
        "6600": [("6605", "Messekosten")],
        "7000": [("6837", "Aufwendungen für Softwarelizenzen")],
        "7100": [("6838", "Cloud-Dienste")],
        "7500": [("6310", "Miete")],
        "7800": [("6650", "Reisekosten Arbeitnehmer")],
        "7900": [("6825", "Rechts- und Beratungskosten"), ("6827", "Abschluss- und Prüfungskosten")],
        "7950": [("6304", "Konzernumlage verbundene Unternehmen")],
        "1400": [("1200", "Forderungen aus Lieferungen und Leistungen")],
        "1800": [("1800", "Bank")],
        "3300": [("3300", "Verbindlichkeiten aus Lieferungen und Leistungen")],
    },
    "PCG": {
        "4000": [("706100", "Prestations de services - abonnements")],
        "4100": [("706200", "Prestations de services - transactions")],
        "5000": [("604000", "Achats de prestations - hébergement")],
        "5100": [("627000", "Services bancaires et assimilés")],
        "6000": [("641100", "Salaires, appointements")],
        "6100": [("645100", "Cotisations à l'URSSAF")],
        "6500": [("623100", "Annonces et insertions")],
        "6600": [("623300", "Foires et expositions")],
        "7000": [("651100", "Redevances pour licences de logiciels")],
        "7100": [("615600", "Maintenance informatique et cloud")],
        "7500": [("613200", "Locations immobilières")],
        "7800": [("625100", "Voyages et déplacements")],
        "7900": [("622600", "Honoraires")],
        "7950": [("628100", "Frais de gestion groupe")],
        "1400": [("411000", "Clients")],
        "1800": [("512000", "Banque")],
        "3300": [("401000", "Fournisseurs")],
    },
    "PGC": {
        "4000": [("705001", "Prestaciones de servicios - suscripciones")],
        "4100": [("705002", "Prestaciones de servicios - transacciones")],
        "5000": [("607000", "Trabajos realizados por otras empresas")],
        "5100": [("626000", "Servicios bancarios y similares")],
        "6000": [("640000", "Sueldos y salarios")],
        "6100": [("642000", "Seguridad Social a cargo de la empresa")],
        "6500": [("627001", "Publicidad")],
        "6600": [("627002", "Ferias y eventos")],
        "7000": [("629001", "Licencias de software")],
        "7100": [("629002", "Servicios cloud")],
        "7500": [("621000", "Arrendamientos y cánones")],
        "7800": [("629003", "Viajes y desplazamientos")],
        "7900": [("623000", "Servicios de profesionales independientes")],
        "7950": [("629900", "Management fee grupo")],
        "1400": [("430000", "Clientes")],
        "1800": [("572000", "Bancos")],
        "3300": [("400000", "Proveedores")],
    },
    "OMFP": {
        "4000": [("704100", "Venituri din servicii - abonamente")],
        "4100": [("704200", "Venituri din servicii - tranzacții")],
        "5000": [("628100", "Alte cheltuieli cu serviciile - hosting")],
        "5100": [("627000", "Cheltuieli cu serviciile bancare")],
        "6000": [("641000", "Cheltuieli cu salariile personalului")],
        "6100": [("646000", "Contribuția asiguratorie pentru muncă")],
        "6500": [("623100", "Cheltuieli de reclamă și publicitate")],
        "6600": [("623200", "Cheltuieli cu evenimente")],
        "7000": [("612200", "Redevențe licențe software")],
        "7100": [("628200", "Servicii cloud")],
        "7500": [("612100", "Cheltuieli cu chiriile")],
        "7800": [("625000", "Cheltuieli cu deplasări, detașări")],
        "7900": [("622000", "Cheltuieli privind comisioanele și onorariile")],
        "7950": [("628900", "Management fee grup")],
        "1400": [("411100", "Clienți")],
        "1800": [("512100", "Conturi la bănci în lei")],
        "3300": [("401000", "Furnizori")],
    },
    "UK_NOMINAL": {
        "4000": [("4000", "Sales - subscriptions")],
        "4100": [("4010", "Sales - transactions")],
        "5000": [("5000", "Cost of sales - hosting")],
        "5100": [("5010", "Merchant fees")],
        "6000": [("7000", "Gross wages")],
        "6100": [("7006", "Employer's NI")],
        "6500": [("6201", "Advertising")],
        "6600": [("6205", "Events and exhibitions")],
        "7000": [("7505", "Software licences")],
        "7100": [("7506", "Cloud services")],
        "7500": [("7100", "Rent")],
        "7800": [("7400", "Travelling")],
        "7900": [("7600", "Legal fees"), ("7601", "Audit and accountancy fees")],
        "7950": [("8205", "Group management charge")],
        "1400": [("1100", "Debtors control")],
        "1800": [("1200", "Bank current account")],
        "3300": [("2100", "Creditors control")],
    },
    "RGS": {
        "4000": [("WOmzNopAbo", "Netto-omzet abonnementen")],
        "4100": [("WOmzNopTra", "Netto-omzet transacties")],
        "5000": [("WKprInkHos", "Inkoopkosten hosting")],
        "5100": [("WKprInkBet", "Betaalkosten")],
        "6000": [("WPerLesSal", "Lonen en salarissen")],
        "6100": [("WPerSocPrem", "Sociale lasten")],
        "6500": [("WBedVkkRek", "Reclamekosten")],
        "6600": [("WBedVkkBeu", "Beurskosten")],
        "7000": [("WBedAutLic", "Licentiekosten software")],
        "7100": [("WBedAutClo", "Clouddiensten")],
        "7500": [("WBedHuiHui", "Huur bedrijfsruimte")],
        "7800": [("WBedVkkRei", "Reiskosten")],
        "7900": [("WBedAlgAdv", "Advieskosten")],
        "7950": [("WBedAlgMan", "Managementvergoeding groep")],
        "1400": [("BVorDebHad", "Debiteuren")],
        "1800": [("BLimBanRba", "Rekening-courant bank")],
        "3300": [("BSchCreHac", "Crediteuren")],
    },
    "KMU": {
        "4000": [("3400", "Dienstleistungserlöse Abonnemente")],
        "4100": [("3410", "Dienstleistungserlöse Transaktionen")],
        "5000": [("4400", "Aufwand für bezogene Dienstleistungen Hosting")],
        "5100": [("4410", "Zahlungsverkehrsgebühren")],
        "6000": [("5000", "Lohnaufwand")],
        "6100": [("5700", "Sozialversicherungsaufwand")],
        "6500": [("6600", "Werbeaufwand")],
        "6600": [("6610", "Messen und Anlässe")],
        "7000": [("6570", "Informatikaufwand Lizenzen")],
        "7100": [("6575", "Cloud-Dienste")],
        "7500": [("6000", "Raumaufwand")],
        "7800": [("6640", "Reisespesen")],
        "7900": [("6530", "Treuhand- und Beratungsaufwand")],
        "7950": [("6590", "Konzernumlage")],
        "1400": [("1100", "Forderungen aus Lieferungen und Leistungen")],
        "1800": [("1020", "Bankguthaben")],
        "3300": [("2000", "Verbindlichkeiten aus Lieferungen und Leistungen")],
    },
}

# Group policy change: from 2025 UK cloud services move from Software licences to Cloud tooling.
# Before 2025 the UK ledger had no separate cloud account in use; 7506 was mapped to 7000.
MAPPING_CHANGES = [
    # chart, local_account, old_group, new_group, change_date (first day new mapping applies)
    ("UK_NOMINAL", "7506", "7000", "7100", "2025-01-01"),
]

# A new local account opened in Romania in Nov 2025 that nobody added to the mapping.
UNMAPPED_ACCOUNT = ("RO01", "OMFP", "628300", "Servicii de securitate cibernetică", "2025-11")

# Same planted issues as fpa-ai-toolkit, so the toolkit finds them when it reads the gold layer.
ANOMALIES = [
    ("FR01", "7900", "2025-11", 4.2, "one-off legal settlement"),
    ("DE02", "6500", "2025-12", "duplicate", "campaign invoice posted twice"),
    ("UK01", "5000", "2025-09", 0.15, "hosting invoice missing (accrual not booked)"),
    ("RO01", "7000", "2025-12", 3.8, "annual licence expensed in one month"),
]

# Romania hadn't booked the December management fee when the ledger was extracted:
# DE01 shows the income, RO01 shows no expense. A classic IC reconciliation break.
MISSING_IC_BOOKING = ("RO01", "2025-12")

FX_START = {"GBP": 0.865, "CHF": 0.985, "RON": 4.92}
FX_DRIFT = {"GBP": -0.0004, "CHF": -0.0022, "RON": 0.0018}  # per month
