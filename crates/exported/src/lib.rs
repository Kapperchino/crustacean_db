use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input};

#[proc_macro_attribute]
pub fn exported(_options: TokenStream, item: TokenStream) -> TokenStream {
    let ItemFn {
        attrs,
        vis,
        sig,
        block,
        ..
    } = parse_macro_input!(item as ItemFn);
    quote! {
        #(#attrs)*
        #[unsafe(no_mangle)]
        #vis #sig {
            crate::flow::contained(move || #block)
        }
    }
    .into()
}
