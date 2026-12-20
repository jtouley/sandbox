//! Is a catalog product a bag of coffee, or gear, merch, a subscription, a bundle? (the original's `classify.py`)
//!
//! The answer is a [`Decision`]: the verdict and the rule that gave it, as one value. The Python returns a
//! `(bool, str)` tuple whose string is parsed elsewhere ("excluded:<rule>", "signals:<n>"); here each kind of
//! reason is a variant, and [`Decision::reason`] renders the same strings for the lake and for parity.

use crate::extract::{COUNTRY, DEMONYM};
use crate::models::CatalogItem;
use crate::py::{self, compile, hit, Rx};
use std::fmt;
use std::sync::LazyLock;

static NOT_COFFEE: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(grinder|kettle|mug|mugs|tumbler|shirt|tee|t-shirt|hoodie|sweatshirt|hat|beanie|cap|tote|bag clip|",
        r"sticker|poster|gift ?card|e-?gift|filters|coffee filter|filter bags?|kone|(paper|cone|basket) filter|filter (papers?|holders?|baskets?|cones?)|dripper|brewer|chemex|aeropress|",
        r"french press|v60|scale|machine|espresso machine|tamper|pitcher|carafe|capsules?|pods?|k-?cups?|",
        r"cold brew (can|concentrate)|concentrate|ready to drink|rtd|cans?|matcha|chai|chocolate bar|",
        r"syrup|class|workshop|merch|apparel|candle|book|socks|bundle|sampler|variety pack|coaster|",
        r"bottle|strainer|glass|mat|towel|ornament|keychain|chocolate[- ]covered|gragee|dragee|",
        r"bonbons?|granola|brittle|toffee bar|",
        r"tasting set|trio|flight|gift box|gift set|\bset\b|instant|steeped|drip bags?|single serve|",
        r"screws?|gaskets?|o-?rings?|burrs|burr set|portafilters?|shower screens?|steam (wands?|tips?)|",
        r"solenoids?|thermostats?|(machine|grinder|spare|replacement) parts?|lids?|java jackets?|cup sleeves?|",
        r"saucers?|(espresso|lungo|cappuccino|latte|demitasse|dosing|tasting) cups?|brush(es)?|cleaner(?! cup)|",
        r"cleaning|descal\w*|shipping protection|relief donation|gift baskets?|weekend experience|repairs?|",
        r"warranty|",
        r"torani|monin|da ?vinci gourmet|ghirardelli|hollander|syrups|coffee ?makers?|moka pot|stovetop|",
        r"analy[sz]ers?|mineral drops|paperback|hardcover|handbook|playbook|classes|toll roasting|pekoe|",
        r"raw (local )?honey|cocoa powder|pur[eé]e|smoothies?( mix)?|coffee server|recurring|installments|",
        r"\d+[- ]month (email )?gift|gift bags?|jute|ecopours?|pre-filled|chocolate (covered )?(espresso|coffee) beans|",
        r"pistachios?|chestnuts|cashews?|knock ?box|tamp(ing)? station|enamel pins?|hot cups?|",
        r"paper cups?|gift collection|handle collection|teamaker|sachets?)\b|^donate\b",
    ))
});
static SAUCE: Rx = LazyLock::new(|| compile(r"(?i)\bsauces?\b"));
static FILTER_GEAR: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(reusable|paper|cellulose|cloth)\b(\W+\w+){0,2}\W+filters?\b|\bfilters? (kit|tool)s?\b|",
        r"\bfilters?,? \d+\s*(vnt|ct|count|pcs)\b|\d+/case\b|\bburlap sacks?\b|\bstarter kit\b",
    ))
});
static SWEETS: Rx = LazyLock::new(|| compile(r"(?i)\b(cand(y|ies)|truffles?|cookies?)\b"));
static DRINKS: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(cold brew|nitro|tonic|soda|latte|lemonade|energy|creamer|horchata|nuts|almonds?|patties|pins?|",
        r"traveler|pour ?overs?|gal(lon)?s?|canned|cappuccino|frappe|kits?)\b",
    ))
});
static FLAVOR_WORDS: Rx = LazyLock::new(|| compile(r"(?i)^(?:latte|cappuccino|nuts|almonds?)$"));
static FLAVORED_COFFEE_TYPE: Rx = LazyLock::new(|| compile(r"(?i)^\s*flavou?red coffees?\s*$"));
static BEANS: Rx = LazyLock::new(|| {
    compile(r"(?i)\b(blend|roast|whole bean|ground|beans|decaf|single[- ]origin|filter packs?|coarse|flavou?red)\b")
});
static SUBSCRIPTION: Rx = LazyLock::new(|| compile(r"(?i)\b(subscriptions?|subscribe)\b"));
static SUBSCRIPTION_TYPE: Rx = LazyLock::new(|| compile(r"(?i)^\s*subscriptions?\s*$"));
static GREEN_TITLE: Rx = LazyLock::new(|| compile(r"(?i)\b(green (coffee|beans?)|unroasted|raw coffee)\b|^green\b"));
static GREEN_META: Rx = LazyLock::new(|| compile(r"(?i)\b(green( coffee| beans?)?|unroasted)\b|^unr\b"));
static TEA_META: Rx = LazyLock::new(|| compile(r"(?i)\b(teas?|herbal|tisane)\b"));
static COFFEE_WORD: Rx = LazyLock::new(|| compile(r"(?i)\bcoffee\b"));
static NOT_COFFEE_TYPE: Rx =
    LazyLock::new(|| compile(r"(?i)\b(merchandise|drinkware|training|events?|powders?|accessor(y|ies))\b"));
static WHOLESALE: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(wholesale|whole sale|resale|b2b|food ?service|frac(tion)?[- ]?packs?)\b|\bcase (of )?\(?\d+\)?|\bcases? of \d+",
    )
});
static WHOLESALE_TAG: Rx =
    LazyLock::new(|| compile(r"(?i)^(?:(wholesale|resale|b2b|food ?service)([-_ ](only|exclusive))?)$"));
static OTHER_META: Rx =
    LazyLock::new(|| compile(r"(?i)\b(equipment|merch|gear|apparel|parts|gift sets?|instants?|samplers?|bundles?)\b"));
static TAG: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)^(?:(\w+ )?(equipment|merch(andise)?|gear|apparel|parts|gift sets?|instants?|samplers?|bundles?|",
        r"green( coffee| beans?)?|unroasted|(loose[- ]leaf )?teas?|herbal teas?|tisanes?))$",
    ))
});
static SWEET_COFFEE: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(flavou?red|coffee|roast(ed)?|decaf|blend|espresso|single[- ]origin|washed|natural|anaerobic|processed)\b",
    )
});
static FLAVORED: Rx = LazyLock::new(|| compile(r"(?i)\bflavou?red\b"));
static PART_NO: Rx = LazyLock::new(|| {
    compile(
        r"\(\d{5,}(\.\d+)?\)|\((?=[A-Z0-9./-]*\d)(?=[A-Z0-9./-]*[A-Z])(?![\d.]+(LBS?|OZ|G|KG)\))[A-Z0-9][A-Z0-9./-]{4,}\)",
    )
});
static PARTS_SELLER: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\|\s*fits\s|^(BFC|La Marzocco|Mahlk[oö]nig|Mazzer|Ceado|Anfim|Bentwood|Rancilio|Etzinger|PUQ ?Press|Egro|",
        r"Nuova Simonelli|Victoria Arduino|Baratza|Fiorenzato|Compak|Breville|Lelit|Profitec|La Spaziale|Faema|Gaggia|",
        r"Bezzera|Synesso|Ditting|Fetco|Urnex|Cafiza|Pallo|Rattleware|Acaia|Hario|Kalita|Comandante|Timemore|",
        r"1Zpresso|Link Roaster|Modbar)\b",
    ))
});
static TEST: Rx = LazyLock::new(|| compile(r"(?i)[\[(]test[\])]|\be2e\b|\btest (coffee|product|batch|item)\b"));
static TEST_CAPS: Rx = LazyLock::new(|| compile(r"^TEST\b|[-–|:]\s*TEST\s*$"));
static COFFEE_WORDS: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(whole bean|single origin|single-origin|blend|espresso|decaf|roast|roasted|washed|natural|honey|",
        r"anaerobic|gesha|geisha|bourbon|typica|caturra|catuai|heirloom|sl28|pacamara|microlot|micro-lot|",
        r"tasting notes?|elevation|masl|varietal|process|flavou?red coffee)\b",
    ))
});
static TEA: Rx = LazyLock::new(|| compile(r"(?i)\b(tea|teas|tisane|herbal)\b(?!.*\bcoffee\b)"));
static TEA_TYPE: Rx = LazyLock::new(|| compile(r"(?i)^\s*(loose[- ]leaf )?teas?\s*$"));
static COFFEE_TYPE: Rx =
    LazyLock::new(|| compile(r"(?i)^\s*(whole[- ]bean |roasted |specialty )?coffees?( beans?)?\s*$"));
static BAG: Rx = LazyLock::new(|| compile(r"(?i)\b(\d+(\.\d+)?\s*(oz|lb|lbs|g|kg)|bag)\b"));
static COFFEES: Rx = LazyLock::new(|| compile(r"(?i)\bcoffees?\b"));

/// The rule that excluded a product outright, in the fixed order they are checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Exclusion {
    NotCoffeeWords,
    TeaTitle,
    TeaType,
    PartNumber,
    PartsSeller,
    TestListing,
    FilterGear,
    Subscription,
    GreenCoffee,
    NotCoffeeType,
    TeaMeta,
    OtherType,
    Tag,
}

impl Exclusion {
    pub fn name(self) -> &'static str {
        match self {
            Exclusion::NotCoffeeWords => "not_coffee_words",
            Exclusion::TeaTitle => "tea_title",
            Exclusion::TeaType => "tea_type",
            Exclusion::PartNumber => "part_number",
            Exclusion::PartsSeller => "parts_seller",
            Exclusion::TestListing => "test_listing",
            Exclusion::FilterGear => "filter_gear",
            Exclusion::Subscription => "subscription",
            Exclusion::GreenCoffee => "green_coffee",
            Exclusion::NotCoffeeType => "not_coffee_type",
            Exclusion::TeaMeta => "tea_meta",
            Exclusion::OtherType => "other_type",
            Exclusion::Tag => "tag",
        }
    }
}

/// Why the rules answered as they did. `is_coffee` is derived from the variant, so a reason and a verdict can never
/// disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Decision {
    Excluded(Exclusion),
    Sauce,
    Sweets,
    Drinks,
    CoffeeWords,
    Country,
    Demonym,
    CoffeeType,
    /// The count of the four independent signals: coffee at two or more.
    Signals(u8),
}

impl Decision {
    pub fn is_coffee(self) -> bool {
        match self {
            Decision::CoffeeWords | Decision::Country | Decision::Demonym | Decision::CoffeeType => true,
            Decision::Signals(n) => n >= 2,
            _ => false,
        }
    }

    /// The reason as the original writes it ("excluded:tea_title", "signals:1").
    pub fn reason(self) -> String {
        match self {
            Decision::Excluded(x) => format!("excluded:{}", x.name()),
            Decision::Sauce => "sauce".into(),
            Decision::Sweets => "sweets".into(),
            Decision::Drinks => "drinks".into(),
            Decision::CoffeeWords => "coffee_words".into(),
            Decision::Country => "country".into(),
            Decision::Demonym => "demonym".into(),
            Decision::CoffeeType => "coffee_type".into(),
            Decision::Signals(n) => format!("signals:{n}"),
        }
    }
}

impl fmt::Display for Decision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason())
    }
}

fn bag_sized(item: &CatalogItem) -> bool {
    item.variants.iter().any(|v| v.grams.is_some_and(|g| (150..=2500).contains(&g)))
}

/// Whether a listing's title, or a bag's label, reads as wholesale ("Wholesale - 5LB", "Case of 6").
pub fn says_wholesale(text: &str) -> bool {
    hit(&WHOLESALE, text)
}

pub fn is_wholesale(item: &CatalogItem) -> bool {
    says_wholesale(&format!("{} | {}", item.title, item.product_type))
        || item.tags.iter().any(|t| hit(&WHOLESALE_TAG, py::strip(t)))
}

/// The first rule that excludes the product outright, or None.
pub fn exclusion(item: &CatalogItem) -> Option<Exclusion> {
    let (title, ptype) = (item.title.as_str(), item.product_type.as_str());
    let head = format!("{title} | {ptype}");
    let checks: [(Exclusion, &dyn Fn() -> bool); 13] = [
        (Exclusion::NotCoffeeWords, &|| hit(&NOT_COFFEE, &head)),
        (Exclusion::TeaTitle, &|| hit(&TEA, title)),
        (Exclusion::TeaType, &|| hit(&TEA_TYPE, ptype)),
        (Exclusion::PartNumber, &|| hit(&PART_NO, title)),
        (Exclusion::PartsSeller, &|| hit(&PARTS_SELLER, title)),
        (Exclusion::TestListing, &|| hit(&TEST, title) || hit(&TEST_CAPS, title)),
        (Exclusion::FilterGear, &|| hit(&FILTER_GEAR, title)),
        (Exclusion::Subscription, &|| hit(&SUBSCRIPTION, title) || hit(&SUBSCRIPTION_TYPE, ptype)),
        (Exclusion::GreenCoffee, &|| hit(&GREEN_TITLE, title) || hit(&GREEN_META, ptype)),
        (Exclusion::NotCoffeeType, &|| hit(&NOT_COFFEE_TYPE, ptype)),
        (Exclusion::TeaMeta, &|| hit(&TEA_META, ptype) && !hit(&COFFEE_WORD, ptype)),
        (Exclusion::OtherType, &|| hit(&OTHER_META, ptype)),
        (Exclusion::Tag, &|| item.tags.iter().any(|t| hit(&TAG, py::strip(t)))),
    ];
    checks.iter().find(|(_, check)| check()).map(|(x, _)| *x)
}

/// The rules' answer and the rule that gave it.
pub fn decision(item: &CatalogItem) -> Decision {
    if let Some(x) = exclusion(item) {
        return Decision::Excluded(x);
    }
    let (title, ptype) = (item.title.as_str(), item.product_type.as_str());
    let head = format!("{title} | {ptype}");
    let tags = item.tags.join(" ");
    let meta = format!("{ptype} | {tags}");
    if hit(&SAUCE, title) && !(hit(&COFFEE_WORDS, title) || hit(&COUNTRY, title)) {
        return Decision::Sauce;
    }
    if hit(&SWEETS, title) && !(hit(&SWEET_COFFEE, title) || hit(&FLAVORED, &meta) || hit(&COUNTRY, title)) {
        return Decision::Sweets;
    }
    let drinks: Vec<&str> = py::find_iter(&DRINKS, title).map(|m| m.as_str()).collect();
    let only_a_flavor = hit(&FLAVORED_COFFEE_TYPE, ptype) && drinks.iter().all(|d| hit(&FLAVOR_WORDS, d));
    if !drinks.is_empty() && !hit(&BEANS, title) && !only_a_flavor {
        return Decision::Drinks;
    }
    if hit(&COFFEE_WORDS, &head) {
        return Decision::CoffeeWords;
    }
    if hit(&COUNTRY, title) {
        return Decision::Country;
    }
    if hit(&DEMONYM, title) {
        return Decision::Demonym;
    }
    if hit(&COFFEE_TYPE, ptype) {
        return Decision::CoffeeType;
    }
    let body = py::prefix(&item.body_text, 1500);
    let signals = [
        hit(&COFFEE_WORDS, &tags) || hit(&COFFEE_WORDS, body),
        hit(&COUNTRY, body) || hit(&DEMONYM, body),
        hit(&COFFEES, &format!("{title} {meta} {body}")),
        bag_sized(item) || hit(&BAG, &head),
    ];
    Decision::Signals(signals.iter().filter(|s| **s).count() as u8)
}

/// The rules' answer: used where no model verdict exists.
pub fn is_coffee(item: &CatalogItem) -> bool {
    decision(item).is_coffee()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Platform, Variant};

    fn item(title: &str, ptype: &str, tags: &[&str], grams: &[i32], body: &str) -> CatalogItem {
        CatalogItem {
            roaster_id: "r.com".into(),
            product_id: "1".into(),
            handle: "h".into(),
            url: "u".into(),
            title: title.into(),
            platform: Platform::Shopify,
            vendor: String::new(),
            product_type: ptype.into(),
            tags: tags.iter().map(|t| t.to_string()).collect(),
            image: None,
            variants: grams
                .iter()
                .enumerate()
                .map(|(i, g)| Variant {
                    variant_id: i.to_string(),
                    title: String::new(),
                    price_usd: None,
                    currency: None,
                    grams: Some(*g),
                    available: None,
                })
                .collect(),
            body_hash: String::new(),
            published_at: None,
            payload_hash: String::new(),
            body_text: body.into(),
        }
    }

    #[test]
    fn reasons() {
        let r = |t: &str, p: &str| decision(&item(t, p, &[], &[], "")).reason();
        assert_eq!(r("Hario V60 Dripper", ""), "excluded:not_coffee_words");
        assert_eq!(r("Earl Grey Tea", ""), "excluded:tea_title");
        assert_eq!(r("Ethiopia Guji", ""), "country");
        assert_eq!(r("Kenyan AA", ""), "demonym");
        assert_eq!(r("House Blend", ""), "coffee_words");
        assert_eq!(r("Survival Sauce Blend", ""), "coffee_words");
        assert_eq!(r("BBQ Sauce", ""), "sauce");
        assert_eq!(r("Classic Black Cold Brew", ""), "drinks");
        assert_eq!(r("Cold Brew Blend", ""), "coffee_words");
        assert_eq!(r("Pumpkin Latte", "Flavored Coffee"), "coffee_words");
        assert_eq!(r("Coffee Subscription", ""), "excluded:subscription");
        assert_eq!(r("Gold Miners Decaf Test", ""), "coffee_words");
        assert_eq!(r("Star of the North - TEST", ""), "excluded:test_listing");
        assert_eq!(r("Gasket (VITE3X10)", ""), "excluded:not_coffee_words");
        assert_eq!(r("Shower Plate (T.1.054)", ""), "excluded:part_number");
        assert_eq!(r("Lot 7", "Coffee"), "coffee_type");
    }

    #[test]
    fn signals() {
        let d = decision(&item("Morning Light", "", &[], &[340], "A coffee from Peru."));
        assert_eq!(d, Decision::Signals(3));
        assert!(d.is_coffee());
        let d = decision(&item("Mystery Box", "", &[], &[], ""));
        assert_eq!(d, Decision::Signals(0));
        assert!(!d.is_coffee());
    }

    #[test]
    fn wholesale() {
        assert!(is_wholesale(&item("House - Wholesale 5LB", "", &[], &[], "")));
        assert!(is_wholesale(&item("House", "", &["B2B Exclusive"], &[], "")));
        assert!(!is_wholesale(&item("House", "", &["wholesale-available"], &[], "")));
    }
}
