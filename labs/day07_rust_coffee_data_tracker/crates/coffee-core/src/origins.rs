//! Coffee-producing countries, their aliases and one-country growing regions (the original's `origins.py`).
//! The lists are copied verbatim, in the same order: the order decides which alternative a pattern tries first.

use crate::py;

pub const COUNTRIES: &[&str] = &[
    "Bolivia",
    "Brazil",
    "Burundi",
    "Cameroon",
    "Central African Republic",
    "China",
    "Colombia",
    "Costa Rica",
    "Cuba",
    "Democratic Republic of the Congo",
    "DR Congo",
    "Congo",
    "Dominican Republic",
    "Ecuador",
    "El Salvador",
    "Ethiopia",
    "Gabon",
    "Guatemala",
    "Guinea",
    "Haiti",
    "Hawaii",
    "Kona",
    "Honduras",
    "India",
    "Indonesia",
    "Sumatra",
    "Java",
    "Sulawesi",
    "Bali",
    "Flores",
    "Ivory Coast",
    "Jamaica",
    "Kenya",
    "Laos",
    "Madagascar",
    "Malawi",
    "Malaysia",
    "Mexico",
    "Myanmar",
    "Nepal",
    "Nicaragua",
    "Panama",
    "Papua New Guinea",
    "Papa New Guinea",
    "Papau New Guinea",
    "Paupau New Guinea",
    "New Guinea",
    "Paraguay",
    "Peru",
    "Philippines",
    "Puerto Rico",
    "Rwanda",
    "Sierra Leone",
    "Sri Lanka",
    "Tanzania",
    "Thailand",
    "Timor-Leste",
    "East Timor",
    "Trinidad and Tobago",
    "Uganda",
    "Venezuela",
    "Vietnam",
    "Yemen",
    "Zambia",
    "Zimbabwe",
];

pub const ALIASES: &[(&str, &str)] = &[
    ("sumatra", "Indonesia"),
    ("java", "Indonesia"),
    ("sulawesi", "Indonesia"),
    ("bali", "Indonesia"),
    ("flores", "Indonesia"),
    ("kona", "United States"),
    ("hawaii", "United States"),
    ("papa new guinea", "Papua New Guinea"),
    ("papau new guinea", "Papua New Guinea"),
    ("paupau new guinea", "Papua New Guinea"),
    ("dr congo", "Democratic Republic of the Congo"),
    ("congo", "Democratic Republic of the Congo"),
    ("east timor", "Timor-Leste"),
];

/// Regions that belong to exactly one country (see the original for why each is here).
pub const REGIONS: &[(&str, &str)] = &[
    ("marcala", "Honduras"),
    ("santa barbara", "Honduras"),
    ("santa bárbara", "Honduras"),
    ("copan", "Honduras"),
    ("copán", "Honduras"),
    ("ocotepeque", "Honduras"),
    ("intibuca", "Honduras"),
    ("intibucá", "Honduras"),
    ("comayagua", "Honduras"),
    ("huila", "Colombia"),
    ("nariño", "Colombia"),
    ("narino", "Colombia"),
    ("cauca", "Colombia"),
    ("tolima", "Colombia"),
    ("quindio", "Colombia"),
    ("quindío", "Colombia"),
    ("risaralda", "Colombia"),
    ("antioquia", "Colombia"),
    ("yirgacheffe", "Ethiopia"),
    ("yirgachefe", "Ethiopia"),
    ("yirga cheffe", "Ethiopia"),
    ("guji", "Ethiopia"),
    ("sidama", "Ethiopia"),
    ("sidamo", "Ethiopia"),
    ("gedeo", "Ethiopia"),
    ("gedeb", "Ethiopia"),
    ("kochere", "Ethiopia"),
    ("hambela", "Ethiopia"),
    ("shakiso", "Ethiopia"),
    ("limu", "Ethiopia"),
    ("jimma", "Ethiopia"),
    ("harrar", "Ethiopia"),
    ("harar", "Ethiopia"),
    ("bench maji", "Ethiopia"),
    ("nyeri", "Kenya"),
    ("kirinyaga", "Kenya"),
    ("murang'a", "Kenya"),
    ("muranga", "Kenya"),
    ("kiambu", "Kenya"),
    ("embu", "Kenya"),
    ("othaya", "Kenya"),
    ("huehuetenango", "Guatemala"),
    ("antigua", "Guatemala"),
    ("acatenango", "Guatemala"),
    ("atitlan", "Guatemala"),
    ("atitlán", "Guatemala"),
    ("fraijanes", "Guatemala"),
    ("coban", "Guatemala"),
    ("cobán", "Guatemala"),
    ("tarrazu", "Costa Rica"),
    ("tarrazú", "Costa Rica"),
    ("apaneca", "El Salvador"),
    ("chalatenango", "El Salvador"),
    ("boquete", "Panama"),
    ("chiriqui", "Panama"),
    ("chiriquí", "Panama"),
    ("jinotega", "Nicaragua"),
    ("matagalpa", "Nicaragua"),
    ("nueva segovia", "Nicaragua"),
    ("chiapas", "Mexico"),
    ("oaxaca", "Mexico"),
    ("veracruz", "Mexico"),
    ("cajamarca", "Peru"),
    ("caranavi", "Bolivia"),
    ("minas gerais", "Brazil"),
    ("sul de minas", "Brazil"),
    ("cerrado mineiro", "Brazil"),
    ("mogiana", "Brazil"),
    ("mantiqueira", "Brazil"),
    ("nyamasheke", "Rwanda"),
    ("huye", "Rwanda"),
    ("kayanza", "Burundi"),
    ("ngozi", "Burundi"),
    ("bugisu", "Uganda"),
    ("mbeya", "Tanzania"),
    ("aceh", "Indonesia"),
    ("gayo", "Indonesia"),
    ("toraja", "Indonesia"),
    ("haraz", "Yemen"),
];

/// The country a region names (the region already lower-cased).
pub fn region_country(region: &str) -> Option<&'static str> {
    REGIONS.iter().find(|(r, _)| *r == region).map(|(_, c)| *c)
}

/// A country name as the catalog spells it: an alias's country, a listed country's own spelling, else title case.
pub fn canonical_country(name: &str) -> String {
    let key = py::strip(name).to_lowercase();
    if let Some((_, c)) = ALIASES.iter().find(|(a, _)| *a == key) {
        return (*c).to_string();
    }
    if let Some(c) = COUNTRIES.iter().find(|c| c.to_lowercase() == key) {
        return (*c).to_string();
    }
    py::title(py::strip(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical() {
        assert_eq!(canonical_country(" sumatra "), "Indonesia");
        assert_eq!(canonical_country("COSTA RICA"), "Costa Rica");
        assert_eq!(canonical_country("atlantis"), "Atlantis");
        assert_eq!(region_country("huila"), Some("Colombia"));
    }
}
