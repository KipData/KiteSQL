// Copyright 2024 KipData/KiteSQL
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// # Examples
///
/// ```
///struct MyStruct {
///   c1: i32,
///   c2: String,
///}
///
///from_tuple!(
///     MyStruct, (
///         c1: i32 => |inner: &mut MyStruct, value| {
///             if let DataValue::Int32(Some(val)) = value {
///                 inner.c1 = val;
///             }
///         },
///         c2: String => |inner: &mut MyStruct, value| {
///             if let DataValue::Utf8(Some(val)) = value {
///                 inner.c2 = val;
///             }
///         }
///     )
/// );
/// ```
#[macro_export]
macro_rules! from_tuple {
    ($struct_name:ident, ($($field_name:ident : $field_type:ty => $closure:expr),+)) => {
        impl ::kite_sql::orm::FromQueryRow for $struct_name {
            fn from_query_row(
                schema: &::kite_sql::types::tuple::SchemaView<'_, '_>,
                tuple: &mut ::kite_sql::db::ResultRow<'_, '_>,
            ) -> ::std::result::Result<Self, ::kite_sql::errors::DatabaseError> {
                fn try_get<T: 'static>(tuple: &mut ::kite_sql::db::ResultRow<'_, '_>, schema: &::kite_sql::types::tuple::SchemaView<'_, '_>, field_name: &str) -> Option<::kite_sql::types::value::DataValue> {
                    let ty = ::kite_sql::types::LogicalType::type_trans::<T>()?;
                    let idx = schema.position(field_name)?;

                    tuple.take_value(idx)?.cast(&ty).ok()
                }

                let mut struct_instance = $struct_name::default();
                $(
                    if let Some(value) = try_get::<$field_type>(tuple, schema, stringify!($field_name)) {
                        $closure(
                            &mut struct_instance,
                            value
                        );
                    }
                )+
                Ok(struct_instance)
            }
        }
    };
}

/// Parses a function parameter list token by token, then calls
/// `$crate::$callback!(@parsed [types] variadic $($context)*)`. Commas split the
/// parameters; a trailing `, ...` makes the last one variadic.
#[doc(hidden)]
#[macro_export]
macro_rules! __function_params {
    ($callback:ident {$($context:tt)*} [$($done:expr,)*] [$($cur:tt)+] , ...) => {
        $crate::$callback!(@parsed [$($done,)* $($cur)+] true $($context)*);
    };
    ($callback:ident {$($context:tt)*} [$($done:expr,)*] [$($cur:tt)+] $(,)?) => {
        $crate::$callback!(@parsed [$($done,)* $($cur)+] false $($context)*);
    };
    ($callback:ident {$($context:tt)*} [] []) => {
        $crate::$callback!(@parsed [] false $($context)*);
    };
    ($callback:ident {$($context:tt)*} [$($done:expr,)*] [$($cur:tt)+] , $($rest:tt)+) => {
        $crate::__function_params!($callback {$($context)*} [$($done,)* $($cur)+,] [] $($rest)+);
    };
    ($callback:ident {$($context:tt)*} [$($done:expr,)*] [$($cur:tt)*] $token:tt $($rest:tt)*) => {
        $crate::__function_params!($callback {$($context)*} [$($done,)*] [$($cur)* $token] $($rest)*);
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __function_new {
    ($struct_name:ident::$function_name:ident($($arg_ty:expr),*), $variadic:expr) => {
        #[derive(Debug)]
        pub(crate) struct $struct_name {
            summary: ::kite_sql::expression::function::FunctionSummary
        }

        impl $struct_name {
            #[allow(unused_mut)]
            pub(crate) fn new() -> ::std::sync::Arc<Self> {
                let function_name = stringify!($function_name).to_lowercase();

                let mut arg_types = Vec::new();
                $({
                    arg_types.push($arg_ty);
                })*

                ::std::sync::Arc::new(Self {
                    summary: ::kite_sql::expression::function::FunctionSummary {
                        name: function_name.into(),
                        arg_types,
                        variadic: $variadic,
                    }
                })
            }
        }
    };
}

/// # Examples
///
/// ```
/// scala_function!(MyFunction::sum(LogicalType::Integer, LogicalType::Integer) -> LogicalType::Integer => |v1: DataValue, v2: DataValue| {
///     DataValue::binary_op(&v1, &v2, &BinaryOperator::Plus)
/// });
///
/// let mut kite_sql = DataBaseBuilder::path("./example").build()?;
/// kite_sql.load(CatalogKind::ScalarFunction(TestFunction::new()))?;
/// ```
///
/// A trailing `, ...` lets the last parameter repeat (one or more times), and the
/// closure receives every argument in one `Vec<DataValue>`:
///
/// ```
/// scala_function!(MyConcat::my_concat(LogicalType::Any, ...) -> LogicalType::Varchar(None, CharLengthUnits::Characters) => |values: Vec<DataValue>| {
///     Ok(DataValue::from(values.iter().map(|v| v.to_string()).collect::<String>()))
/// });
/// ```
#[macro_export]
macro_rules! scala_function {
    ($struct_name:ident::$function_name:ident($($params:tt)*) -> $($rest:tt)*) => {
        $crate::__function_params!(scala_function {$struct_name::$function_name -> $($rest)*} [] [] $($params)*);
    };
    (@parsed [$($arg_ty:expr),*] false $struct_name:ident::$function_name:ident -> $return_ty:expr => $closure:expr) => {
        $crate::__function_new!($struct_name::$function_name($($arg_ty),*), false);

        impl ::kite_sql::expression::function::scala::ScalarFunctionImpl for $struct_name {
            #[allow(unused_variables, clippy::redundant_closure_call)]
            fn eval(&self, args: &[::kite_sql::planner::ExprRef], arena: &dyn ::kite_sql::planner::MetaArena, tuple: Option<&dyn ::kite_sql::types::tuple::Input>) -> Result<::kite_sql::types::value::DataValue, ::kite_sql::errors::DatabaseError> {
                let mut _index = 0;

                $closure($({
                    let mut value = arena.expression(args[_index]).eval(arena, tuple)?.into_owned();
                    _index += 1;

                    value = value.cast(&$arg_ty)?;
                    value
                }, )*)
            }

            $crate::scala_function!(@common $return_ty);
        }
    };
    (@parsed [$($arg_ty:expr),+] true $struct_name:ident::$function_name:ident -> $return_ty:expr => $closure:expr) => {
        $crate::__function_new!($struct_name::$function_name($($arg_ty),+), true);

        impl ::kite_sql::expression::function::scala::ScalarFunctionImpl for $struct_name {
            #[allow(clippy::redundant_closure_call)]
            fn eval(&self, args: &[::kite_sql::planner::ExprRef], arena: &dyn ::kite_sql::planner::MetaArena, tuple: Option<&dyn ::kite_sql::types::tuple::Input>) -> Result<::kite_sql::types::value::DataValue, ::kite_sql::errors::DatabaseError> {
                let arg_types = &self.summary.arg_types;
                let mut values = Vec::with_capacity(args.len());

                for (i, arg) in args.iter().enumerate() {
                    let value = arena.expression(*arg).eval(arena, tuple)?.into_owned();
                    let ty = arg_types.get(i).or(arg_types.last()).expect("a variadic function declares a parameter");
                    values.push(value.cast(ty)?);
                }
                $closure(values)
            }

            $crate::scala_function!(@common $return_ty);
        }
    };
    (@common $return_ty:expr) => {
        fn monotonicity(&self) -> Option<::kite_sql::expression::function::scala::FuncMonotonicity> {
            todo!()
        }

        fn return_type(&self) -> &::kite_sql::types::LogicalType {
            &$return_ty
        }

        fn summary(&self) -> &::kite_sql::expression::function::FunctionSummary {
            &self.summary
        }
    };
}

/// # Examples
///
/// ```
/// table_function!(MyTableFunction::test_numbers(LogicalType::Integer) -> [c1: LogicalType::Integer, c2: LogicalType::Integer] => (|v1: DataValue| {
///     let num = v1.i32().unwrap();
///
///     Ok(Box::new((0..num)
///         .into_iter()
///         .map(|i| Ok(Tuple::new(None, vec![
///                 DataValue::Int32(Some(i)),
///                 DataValue::Int32(Some(i)),
///             ])))) as TableFunctionIter)
///     }));
///
///     let mut kite_sql = DataBaseBuilder::path("./example").build()?;
///     kite_sql.load(CatalogKind::TableFunction(MyTableFunction::new()))?;
/// ```
#[macro_export]
macro_rules! table_function {
    ($struct_name:ident::$function_name:ident($($params:tt)*) -> $($rest:tt)*) => {
        $crate::__function_params!(table_function {$struct_name::$function_name -> $($rest)*} [] [] $($params)*);
    };
    (@parsed [$($arg_ty:expr),*] false $struct_name:ident::$function_name:ident -> [$($output_name:ident: $output_ty:expr),*] => $closure:expr) => {
        $crate::__function_new!($struct_name::$function_name($($arg_ty),*), false);

        impl ::kite_sql::expression::function::table::TableFunctionImpl for $struct_name {
            #[allow(unused_variables, clippy::redundant_closure_call)]
            fn eval(&self, args: &[::kite_sql::planner::ExprRef], arena: &dyn ::kite_sql::planner::MetaArena) -> Result<::kite_sql::expression::function::table::TableFunctionIter, ::kite_sql::errors::DatabaseError> {
                let mut _index = 0;

                $closure($({
                    let mut value = arena.expression(args[_index]).eval::<[::kite_sql::types::value::DataValue]>(arena, None)?.into_owned();
                    _index += 1;

                    value = value.cast(&$arg_ty)?;
                    value
                }, )*)
            }

            fn summary(&self) -> &::kite_sql::expression::function::FunctionSummary {
                &self.summary
            }

            fn output_schema_into(&self, table_arena: &mut ::kite_sql::planner::TableArena, schema: &mut ::kite_sql::types::tuple::Schema) {
                $({
                    schema.push(table_arena.alloc_column(
                        ::kite_sql::catalog::column::ColumnCatalog::new(stringify!($output_name).to_lowercase(), true, ::kite_sql::catalog::column::ColumnDesc::new($output_ty, None, false, None).unwrap()),
                    ));
                })*
            }
        }
    };
    (@parsed [$($arg_ty:expr),+] true $struct_name:ident::$function_name:ident -> [$($output_name:ident: $output_ty:expr),*] => $closure:expr) => {
        $crate::__function_new!($struct_name::$function_name($($arg_ty),+), true);

        impl ::kite_sql::expression::function::table::TableFunctionImpl for $struct_name {
            #[allow(clippy::redundant_closure_call)]
            fn eval(&self, args: &[::kite_sql::planner::ExprRef], arena: &dyn ::kite_sql::planner::MetaArena) -> Result<::kite_sql::expression::function::table::TableFunctionIter, ::kite_sql::errors::DatabaseError> {
                let arg_types = &self.summary.arg_types;
                let mut values = Vec::with_capacity(args.len());

                for (i, arg) in args.iter().enumerate() {
                    let value = arena.expression(*arg).eval::<[::kite_sql::types::value::DataValue]>(arena, None)?.into_owned();
                    let ty = arg_types.get(i).or(arg_types.last()).expect("a variadic function declares a parameter");
                    values.push(value.cast(ty)?);
                }
                $closure(values)
            }

            fn summary(&self) -> &::kite_sql::expression::function::FunctionSummary {
                &self.summary
            }

            fn output_schema_into(&self, table_arena: &mut ::kite_sql::planner::TableArena, schema: &mut ::kite_sql::types::tuple::Schema) {
                $({
                    schema.push(table_arena.alloc_column(
                        ::kite_sql::catalog::column::ColumnCatalog::new(stringify!($output_name).to_lowercase(), true, ::kite_sql::catalog::column::ColumnDesc::new($output_ty, None, false, None).unwrap()),
                    ));
                })*
            }
        }
    };
}
