//! Derives for `duckdb-neo`'s value, vector, and raw handle traits.

use proc_macro::TokenStream;
use syn::spanned::Spanned;

mod entrypoint;
mod struct_fields;
mod struct_value;
mod struct_vector;
mod union;

pub use entrypoint::parse;
pub(crate) use struct_value::{
    as_duckdb_type, as_from_value, as_to_value, derive_duckdb_type, derive_from_value, derive_to_value,
};
pub(crate) use struct_vector::as_native_element;
pub(crate) use union::as_duckdb_union;

pub(crate) fn as_duckdb(input: &syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    struct_fields::StructFields::new(input, "AsDuckDB")?;
    let logical_type = as_duckdb_type(input)?;
    let to_value = as_to_value(input)?;
    let from_value = as_from_value(input)?;
    let native_element = as_native_element(input)?;
    Ok(quote::quote! {
        #logical_type
        #to_value
        #from_value
        #native_element
    })
}

/// Pick the handle field: the one marked `#[raw]`, the only field, or the field named `handle`.
fn raw_handle_field(input: &syn::DeriveInput) -> syn::Result<(syn::Member, &syn::Type, &syn::Fields)> {
    let syn::Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(input.span(), "raw handle derives only support structs"));
    };
    let fields: Vec<(syn::Member, &syn::Field)> = data
        .fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let member = match &field.ident {
                Some(ident) => syn::Member::Named(ident.clone()),
                None => syn::Member::Unnamed(index.into()),
            };
            (member, field)
        })
        .collect();

    let marked: Vec<_> = fields
        .iter()
        .filter(|(_, field)| field.attrs.iter().any(|attr| attr.path().is_ident("raw")))
        .collect();
    let selected = match marked.as_slice() {
        [one] => Some(*one),
        [] if fields.len() == 1 => fields.first(),
        [] => fields
            .iter()
            .find(|(_, field)| field.ident.as_ref().is_some_and(|ident| ident == "handle")),
        _ => return Err(syn::Error::new(input.span(), "only one field may be marked #[raw]")),
    };
    let Some((member, field)) = selected else {
        return Err(syn::Error::new(
            input.span(),
            "mark the handle field with #[raw], or name it `handle`",
        ));
    };
    Ok((member.clone(), &field.ty, &data.fields))
}

/// The pointee of a `NonNull<T>` handle field, whose raw handle is `*mut T`.
fn non_null_pointee(ty: &syn::Type) -> Option<&syn::Type> {
    let path = match ty {
        syn::Type::Path(path) => path,
        // `macro_rules!` wraps `$ty` fragments in an invisible group.
        syn::Type::Group(group) => return non_null_pointee(&group.elem),
        syn::Type::Paren(paren) => return non_null_pointee(&paren.elem),
        _ => return None,
    };
    let segment = path.path.segments.last()?;
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    match args.args.iter().collect::<Vec<_>>().as_slice() {
        [syn::GenericArgument::Type(pointee)] if segment.ident == "NonNull" => Some(pointee),
        _ => None,
    }
}

pub(crate) fn derive_as_raw(input: syn::DeriveInput) -> TokenStream {
    let (member, ty, _) = match raw_handle_field(&input) {
        Ok(v) => v,
        Err(e) => return e.to_compile_error().into(),
    };
    let (raw_ty, get) = match non_null_pointee(ty) {
        Some(pointee) => (quote::quote!(*mut #pointee), quote::quote!(self.#member.as_ptr())),
        None => (quote::quote!(#ty), quote::quote!(self.#member)),
    };
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    quote::quote! {
        impl #impl_generics ::duckdb_neo::AsRaw for #name #ty_generics #where_clause {
            type Raw = #raw_ty;

            unsafe fn get_raw(&self) -> Self::Raw {
                #get
            }
        }
    }
    .into()
}

pub(crate) fn derive_from_raw(input: syn::DeriveInput) -> TokenStream {
    let (member, ty, fields) = match raw_handle_field(&input) {
        Ok(v) => v,
        Err(e) => return e.to_compile_error().into(),
    };
    let handle = match non_null_pointee(ty) {
        // SAFETY: `from_raw`'s contract requires a valid, hence non-null, handle.
        Some(_) => quote::quote!(unsafe { ::core::ptr::NonNull::new_unchecked(raw) }),
        None => quote::quote!(raw),
    };
    let others = fields
        .iter()
        .enumerate()
        .map(|(index, field)| match &field.ident {
            Some(ident) => syn::Member::Named(ident.clone()),
            None => syn::Member::Unnamed(index.into()),
        })
        .filter(|other| *other != member);
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    quote::quote! {
        impl #impl_generics ::duckdb_neo::FromRaw for #name #ty_generics #where_clause {
            unsafe fn from_raw(raw: Self::Raw) -> Self {
                Self {
                    #member: #handle,
                    #(#others: ::core::default::Default::default(),)*
                }
            }
        }
    }
    .into()
}

pub(crate) fn derive_drop_handle(input: syn::DeriveInput) -> TokenStream {
    let (member, ty, _) = match raw_handle_field(&input) {
        Ok(v) => v,
        Err(e) => return e.to_compile_error().into(),
    };
    // The destroy call nulls its argument, which a `NonNull` field cannot hold.
    let handle = match non_null_pointee(ty) {
        Some(_) => quote::quote!(&mut self.#member.as_ptr()),
        None => quote::quote!(&mut self.#member),
    };
    let destroy = match input.attrs.iter().find(|attr| attr.path().is_ident("drop_handle")) {
        Some(attr) => match attr.parse_args::<syn::Expr>() {
            Ok(destroy) => destroy,
            Err(e) => return e.to_compile_error().into(),
        },
        None => {
            return syn::Error::new(input.span(), "name the destroy call with #[drop_handle(...)]")
                .to_compile_error()
                .into();
        }
    };
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    quote::quote! {
        impl #impl_generics ::core::ops::Drop for #name #ty_generics #where_clause {
            fn drop(&mut self) {
                let _ = ::duckdb_neo::api::call_no_err!(#destroy, #handle);
            }
        }
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::as_duckdb;

    #[test]
    fn umbrella_derive_emits_all_implementations() {
        let input = syn::parse_quote!(
            struct Record {
                value: Option<i32>,
            }
        );
        let output = syn::parse2::<syn::File>(as_duckdb(&input).unwrap()).unwrap();
        let traits = output
            .items
            .iter()
            .filter_map(|item| {
                let syn::Item::Impl(item) = item else {
                    return None;
                };
                item.trait_
                    .as_ref()
                    .map(|(_, path, _)| path.segments.last().unwrap().ident.to_string())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            traits,
            [
                "DuckDBType",
                "ToValue",
                "FromValue",
                "NativeElement",
                "ReadableNativeElement",
                "WritableNativeElement"
            ]
        );
    }

    #[test]
    fn umbrella_derive_rejects_invalid_input() {
        let input = syn::parse_quote!(
            enum Invalid {
                Value,
            }
        );
        assert_eq!(
            as_duckdb(&input).unwrap_err().to_string(),
            "AsDuckDB requires a struct with named fields"
        );
        let input = syn::parse_quote!(
            struct Required {
                value: i32,
            }
        );
        assert!(as_duckdb(&input).is_ok());
    }
}
