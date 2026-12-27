module.exports = async (payload) => {
    throw new Error(`cannot do ${payload.what}`);
};
