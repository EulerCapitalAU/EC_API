#include <cmath>
#include <optional>
#include <Python.h>
#include <pybind11/pybind11.h>
#include "ticks.h" 
#include "data_fields_cqg.h"
#include "data_extractors_cqg.h"

namespace py = pybind11;

static inline Py_ssize_t seq_size(const PyObject* obj) {
    return PyList_Check(obj) ? PyList_GET_SIZE(obj) : PyTuple_GET_SIZE(obj);
}
static inline PyObject* seq_get(const PyObject* obj, Py_ssize_t i) {
    return PyList_Check(obj) ? PyList_GET_ITEM(obj, i) : PyTuple_GET_ITEM(obj, i);
}

double make_float(double significand, double exponent, int sign) {
    return (sign == 0 ? 1.0 : -1.0) * significand * pow(10, exponent);
}

int get_parsed_rtmd_index_from_policy(DataExtractionPolicy policy) {
    switch (policy) {
        case DataExtractionPolicy::ExtractTradeTickCQG:
            return ParsedRTMDCQG::Quote;
        default:
            throw std::invalid_argument("unhandled policy");
    }
}

template <typename T>
constexpr int idx(T field) {return static_cast<int>(field);}

std::optional<TradeTick> extract_trade_tick_CQG(const PyObject* raw_tick) {    
    // max size check
    if (seq_size(raw_tick) <= QuoteCQG::Q_CORRECT_PRICE_SCALE) return std::nullopt;

    // Quote type check
    PyObject* q_type = seq_get(raw_tick, QuoteCQG::Q_TYPE);
    if (!PyLong_Check(q_type)) {return std::nullopt;}
    if (PyLong_AsLong(q_type)!=static_cast<int>(QuoteTypeCQG::Trade)) {return std::nullopt;}
    
    // C-style Extract (for speed) then calculate
    PyObject* ts = seq_get(raw_tick, QuoteCQG::Q_UTC_TIME);
    PyObject* px = seq_get(raw_tick, QuoteCQG::Q_SCALED_PRICE);
    PyObject* scl = seq_get(raw_tick, QuoteCQG::Q_CORRECT_PRICE_SCALE);
    PyObject* v_sig = seq_get(raw_tick, QuoteCQG::Q_VOL_SIGNIFICAND);
    PyObject* v_exp = seq_get(raw_tick, QuoteCQG::Q_VOL_EXPONENT);
    
    if (!PyNumber_Check(ts) || !PyNumber_Check(px) || !PyNumber_Check(scl) || 
     !PyNumber_Check(v_sig) || !PyNumber_Check(v_exp)) {return std::nullopt;}
    
    double timestamp = PyFloat_AsDouble(ts);
    double price = PyFloat_AsDouble(px) * PyFloat_AsDouble(scl);
    double volume = make_float(PyFloat_AsDouble(v_sig), PyFloat_AsDouble(v_exp), 0);
    
    return TradeTick{timestamp, price, volume};
}


std::optional<TradeTick> extract_raw_tick(const PyObject* raw_tick, DataExtractionPolicy policy) {    
    switch (policy) {
        case DataExtractionPolicy::ExtractTradeTickCQG:
            return extract_trade_tick_CQG(raw_tick);
        /* other extraction policy*/ 
        default:
            return std::nullopt;
    }
};
