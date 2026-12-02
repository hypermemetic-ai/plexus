//! Whether what a service offers has every method an interface asks for.
use std::collections::HashSet;

use plexus_ir::{Field, Ir, Method, Returns, Shape, Ty, TypeDef};

/// Read an interface a caller handed in, refusing one that can't be checked.
pub fn read(json: &str) -> Result<Ir, String> {
    let ir = Ir::read_lenient(json).map_err(|e| e.0)?.ir;
    if ir.methods.is_empty() {
        return Err("the interface names no method, so it would accept anything".into());
    }
    if !ir.children.is_empty() {
        return Err("an interface with children can't be checked yet".into());
    }
    Ok(ir)
}

/// What is missing or different, a line for each. Empty when it fits.
pub fn misses(wanted: &Ir, offered: &Ir) -> Vec<String> {
    let mut out = Vec::new();
    let keys = |ir: &Ir| ir.context.as_ref().map(|c| (plain(&c.keys), c.fails.clone()));
    let mut seen = HashSet::new();
    let context_types = wanted.context.iter().all(|c| {
        fields(&c.keys, wanted, offered, &mut seen)
            && c.fails.iter().all(|t| same(t, wanted, offered, &mut seen))
    });
    if keys(wanted) != keys(offered) || !context_types {
        out.push("the keys it is opened with differ".into());
    }
    for method in &wanted.methods {
        match offered.methods.iter().find(|m| m.name == method.name) {
            None => out.push(format!("{} is missing", method.name)),
            Some(found) if !fits(method, found, wanted, offered) => {
                out.push(format!("{} differs", method.name))
            }
            Some(_) => {}
        }
    }
    out
}

fn fits(a: &Method, b: &Method, wanted: &Ir, offered: &Ir) -> bool {
    let one = |m: &Method| {
        (
            plain(&m.params),
            m.returns.clone(),
            m.fails.clone(),
            m.input.clone(),
            m.progress.clone(),
        )
    };
    if one(a) != one(b) {
        return false;
    }
    // A fresh set: a type that differs must fail every method that uses it.
    let mut seen = HashSet::new();
    let answer = match &a.returns {
        Returns::Nothing => None,
        Returns::One(t) | Returns::Stream(t) => Some(t),
    };
    fields(&a.params, wanted, offered, &mut seen)
        && [answer, a.fails.as_ref(), a.input.as_ref(), a.progress.as_ref()]
            .into_iter()
            .flatten()
            .all(|t| same(t, wanted, offered, &mut seen))
}

/// The same type in both, down through every type it names.
fn same(ty: &Ty, wanted: &Ir, offered: &Ir, seen: &mut HashSet<String>) -> bool {
    match ty {
        Ty::Prim(_) => true,
        Ty::List(t) | Ty::Option(t) | Ty::Map(t) => same(t, wanted, offered, seen),
        Ty::Tuple(ts) => ts.iter().all(|t| same(t, wanted, offered, seen)),
        Ty::Named(name) => {
            if !seen.insert(name.clone()) {
                return true;
            }
            let find = |ir: &'_ Ir| -> Option<TypeDef> {
                ir.types.iter().find(|t| &t.name == name).cloned()
            };
            let (Some(a), Some(b)) = (find(wanted), find(offered)) else {
                return false;
            };
            if shape(&a.shape) != shape(&b.shape) {
                return false;
            }
            match &a.shape {
                Shape::Record(fs) | Shape::Variant(fs) | Shape::Enum(fs) => {
                    fields(fs, wanted, offered, seen)
                }
                Shape::Alias(t, _) => same(t, wanted, offered, seen),
            }
        }
    }
}

fn fields(fs: &[Field], wanted: &Ir, offered: &Ir, seen: &mut HashSet<String>) -> bool {
    fs.iter().all(|f| {
        f.ty.iter().all(|t| same(t, wanted, offered, seen))
            && f.record.iter().all(|r| fields(r, wanted, offered, seen))
    })
}

/// Fields without what is only said to a reader.
fn plain(fs: &[Field]) -> Vec<Field> {
    fs.iter()
        .map(|f| Field {
            doc: String::new(),
            deprecated: None,
            record: f.record.as_deref().map(plain),
            ..f.clone()
        })
        .collect()
}

fn shape(s: &Shape) -> Shape {
    match s {
        Shape::Record(f) => Shape::Record(plain(f)),
        Shape::Variant(f) => Shape::Variant(plain(f)),
        Shape::Enum(f) => Shape::Enum(plain(f)),
        Shape::Alias(t, limits) => Shape::Alias(t.clone(), limits.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn ir(phase: &str, methods: Value) -> Ir {
        let v = json!({"ir":"plexus/0","activation":"kiln","types":[
            {"name":"reading","record":[{"name":"phase","type":"phase"}]},
            {"name":"phase","enum":[{"name":phase}]}],"methods":methods});
        Ir::read(&v.to_string()).unwrap()
    }
    fn heat(doc: &str, ty: &str) -> Value {
        json!({"name":"heat","doc":doc,"async":true,"params":[{"name":"cone","type":ty}],"stream":"reading"})
    }

    #[test]
    fn extra_methods_and_other_words_fit() {
        let wanted = ir("holding", json!([heat("a", "u8")]));
        let more = ir("holding", json!([heat("b", "u8"), {"name":"log","params":[]}]));
        assert!(misses(&wanted, &more).is_empty());
        assert_eq!(misses(&more, &wanted), ["log is missing"]);
    }

    #[test]
    fn a_parameter_or_a_type_below_the_answer_that_differs_is_named() {
        let wanted = ir("holding", json!([heat("", "u8")]));
        assert_eq!(misses(&wanted, &ir("holding", json!([heat("", "u16")]))), ["heat differs"]);
        assert_eq!(misses(&wanted, &ir("cooling", json!([heat("", "u8")]))), ["heat differs"]);
    }

    #[test]
    fn an_interface_that_asks_for_nothing_is_refused() {
        assert!(read(r#"{"ir":"plexus/0","activation":"kiln","methods":[]}"#).is_err());
    }
}
